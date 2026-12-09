"""Public Python facade for Tessera v0.5 (UML 01 Interface Layer)."""

from __future__ import annotations

import datetime as dt
import os
from collections.abc import Iterator, Sequence
from pathlib import Path
from typing import Any

import httpx
import pyarrow as pa

from tessera.adapters import AdapterRegistry, default_registry
from tessera.catalog import (
    OverlapGroup,
    ScanReport,
    detect_overlaps,
    register_legacy_root,
    write_data_map,
)
from tessera.config import (
    SecretRedactor,
    TesseraConfig,
    init_home,
    load_config,
    probe_path_accessible,
)
from tessera.consolidate import (
    AdoptReport,
    ConsolidationEngine,
    ConsolidationReport,
    RetireReport,
    adopt_eodhd_receipts,
)
from tessera.errors import ArchiveOfflineError
from tessera.ingest import (
    HttpTransport,
    IngestPipeline,
    RunSummary,
    Subscription,
    add_subscription,
    load_subscriptions,
    set_subscription_status,
)
from tessera.models import (
    AssetClass,
    DataChange,
    DataModel,
    Dataset,
    FrozenSnapshot,
    Interval,
    PriceBasis,
    ReadResult,
    SubStatus,
)
from tessera.storage import (
    CatalogDB,
    SnapshotManager,
    TieringManager,
    TieringReport,
    read_dataset,
    stream_parquet,
)

__all__ = ["Tessera"]


class Tessera:
    """High-level entry point uniting catalog, ingest, tiering, snapshots, and reads."""

    def __init__(
        self,
        config: TesseraConfig,
        *,
        adapters: AdapterRegistry | None = None,
        http_transport: httpx.BaseTransport | None = None,
    ) -> None:
        self.config = config
        self.db = CatalogDB(config.catalog_path)
        self.adapters = adapters if adapters is not None else default_registry()
        self.redactor = SecretRedactor()
        for adapter in self.adapters.list_adapters():
            if adapter.credential_env:
                self.redactor.register(os.environ.get(adapter.credential_env))
        self.transport = HttpTransport(redactor=self.redactor, transport=http_transport)
        self.pipeline = IngestPipeline(self.db, config, self.adapters, self.transport)
        self.tiering = TieringManager(self.db, config)
        self.snapshots = SnapshotManager(self.db, config)
        self.consolidation = ConsolidationEngine(self.db, config)

    @classmethod
    def open(
        cls,
        home: Path | str | None = None,
        *,
        adapters: AdapterRegistry | None = None,
        http_transport: httpx.BaseTransport | None = None,
    ) -> Tessera:
        """Open an initialized Tessera data home."""
        return cls(load_config(home), adapters=adapters, http_transport=http_transport)

    @classmethod
    def init(
        cls,
        home: Path | str | None = None,
        *,
        archive_root: Path | str | None = None,
        archive_after_days: int = 90,
    ) -> Tessera:
        """Initialize a new Tessera data home and open it."""
        cfg = init_home(home, archive_root=archive_root, archive_after_days=archive_after_days)
        app = cls(cfg)
        app.write_data_map()
        return app

    def close(self) -> None:
        self.transport.close()
        self.db.close()

    def __enter__(self) -> Tessera:
        return self

    def __exit__(self, *_: Any) -> None:
        self.close()

    # ── Discovery ─────────────────────────────────────────────────────────

    def where(self) -> dict[str, Any]:
        """Return authoritative paths and high-level holdings counts."""
        return {
            "data_home": str(self.config.data_home),
            "archive_root": str(self.config.archive_root),
            "catalog_path": str(self.config.catalog_path),
            "subscriptions_path": str(self.config.subscriptions_path),
            "data_map_path": str(self.config.data_map_path),
            "datasets": len(self.db.list_datasets()),
            "external_roots": self.db.list_external_roots(),
        }

    def find(
        self,
        query: str = "",
        *,
        source: str | None = None,
        model: DataModel | str | None = None,
        interval: Interval | str | None = None,
        asset_class: AssetClass | str | None = None,
        limit: int = 100,
    ) -> list[Dataset]:
        """Search the central catalog via FTS5 + typed filters."""
        return self.db.search_catalog(
            query,
            source=source,
            model=model,
            interval=interval,
            asset_class=asset_class,
            limit=limit,
        )

    def write_data_map(self) -> Path:
        return write_data_map(self.db, self.config)

    def doctor(self) -> dict[str, Any]:
        """Run non-destructive health diagnostics (archive probe, SQLite WAL, credentials)."""
        archive_ok = True
        archive_error: str | None = None
        try:
            probe_path_accessible(
                self.config.archive_root, timeout_s=self.config.mount_probe_timeout_s
            )
        except ArchiveOfflineError as exc:
            archive_ok = False
            archive_error = str(exc)

        creds: dict[str, bool] = {}
        for adapter in self.adapters.list_adapters():
            if adapter.credential_env:
                creds[adapter.credential_env] = bool(os.environ.get(adapter.credential_env))

        with self.db.read() as conn:
            journal_mode = str(conn.execute("PRAGMA journal_mode").fetchone()[0])
            integrity = str(conn.execute("PRAGMA quick_check").fetchone()[0])
            quarantine_count = int(
                conn.execute("SELECT COUNT(*) FROM quarantine_rows").fetchone()[0]
            )

        return {
            "ok": archive_ok and integrity == "ok",
            "data_home": str(self.config.data_home),
            "archive_root": str(self.config.archive_root),
            "archive_accessible": archive_ok,
            "archive_error": archive_error,
            "sqlite_journal_mode": journal_mode,
            "sqlite_integrity": integrity,
            "datasets": len(self.db.list_datasets()),
            "quarantine_rows": quarantine_count,
            "external_roots": self.db.list_external_roots(),
            "credentials_configured": creds,
        }

    def register_legacy(
        self,
        path: Path | str,
        *,
        kind: str = "parquet_dir",
        source: str | None = None,
        model: DataModel = DataModel.DAILY_BARS,
        interval: Interval = Interval.D1,
        asset_class: AssetClass = AssetClass.EQUITY,
        basis: PriceBasis = PriceBasis.RAW,
        symbol_col: str | None = None,
        date_col: str | None = None,
    ) -> ScanReport:
        report = register_legacy_root(
            self.db,
            self.config,
            path,
            kind=kind,
            source=source,
            model=model,
            interval=interval,
            asset_class=asset_class,
            basis=basis,
            symbol_col=symbol_col,
            date_col=date_col,
        )
        self.write_data_map()
        return report

    def overlaps(self) -> list[OverlapGroup]:
        return detect_overlaps(self.db)

    # ── Read & Stream ─────────────────────────────────────────────────────

    def read(
        self,
        dataset_id: str,
        *,
        start: dt.date | None = None,
        end: dt.date | None = None,
        basis: PriceBasis = PriceBasis.RAW,
        require_coverage: bool = False,
        reference_date: dt.date | None = None,
    ) -> ReadResult:
        return read_dataset(
            self.db,
            self.config,
            dataset_id,
            start=start,
            end=end,
            basis=basis,
            require_coverage=require_coverage,
            reference_date=reference_date,
        )

    def stream_files(
        self,
        files: Sequence[Path],
        *,
        columns: Sequence[str] | None = None,
        date_col: str | None = None,
        start: dt.date | dt.datetime | None = None,
        end: dt.date | dt.datetime | None = None,
        symbol: str | None = None,
        symbol_col: str | None = None,
        batch_size: int = 8192,
    ) -> Iterator[pa.RecordBatch]:
        return stream_parquet(
            files,
            columns=columns,
            date_col=date_col,
            start=start,
            end=end,
            symbol=symbol,
            symbol_col=symbol_col,
            batch_size=batch_size,
        )

    def changes(self, dataset_id: str) -> list[DataChange]:
        return self.db.get_changes(dataset_id)

    # ── Subscriptions & Run ───────────────────────────────────────────────

    def subs_list(self) -> list[Subscription]:
        return load_subscriptions(self.config.subscriptions_path)

    def subs_add(
        self,
        *,
        source: str,
        symbol: str,
        model: DataModel = DataModel.DAILY_BARS,
        interval: Interval = Interval.D1,
        asset_class: AssetClass = AssetClass.EQUITY,
        calendar: str | None = None,
        history_start: dt.date | None = None,
        lookback_days: int | None = None,
        pin_warm: bool = False,
    ) -> list[Subscription]:
        sub = Subscription(
            source=source.lower(),
            symbol=symbol,
            model=model,
            interval=interval,
            asset_class=asset_class,
            calendar=calendar,
            history_start=history_start,
            lookback_days=(
                lookback_days if lookback_days is not None else self.config.default_lookback_days
            ),
            pin_warm=pin_warm,
            status=SubStatus.ACTIVE,
        )
        return add_subscription(self.config.subscriptions_path, sub)

    def subs_pause(
        self, source: str, symbol: str, model: DataModel, *, interval: Interval = Interval.D1
    ) -> bool:
        return set_subscription_status(
            self.config.subscriptions_path,
            source,
            symbol,
            model,
            SubStatus.PAUSED,
            interval=interval,
        )

    def subs_resume(
        self, source: str, symbol: str, model: DataModel, *, interval: Interval = Interval.D1
    ) -> bool:
        return set_subscription_status(
            self.config.subscriptions_path,
            source,
            symbol,
            model,
            SubStatus.ACTIVE,
            interval=interval,
        )

    def subs_remove(
        self, source: str, symbol: str, model: DataModel, *, interval: Interval = Interval.D1
    ) -> bool:
        return set_subscription_status(
            self.config.subscriptions_path,
            source,
            symbol,
            model,
            SubStatus.RETIRED,
            interval=interval,
        )

    def run(
        self,
        *,
        source_filter: str | None = None,
        archive: bool = False,
        now_utc: dt.datetime | None = None,
    ) -> RunSummary:
        summary = self.pipeline.run_subscriptions(source_filter=source_filter, now_utc=now_utc)
        if archive and self.config.tiering.enabled:
            today = (now_utc or dt.datetime.now(dt.UTC)).date()
            self.tiering.archive_cold(today=today)
        self.write_data_map()
        return summary

    # ── Tiering & Snapshots ───────────────────────────────────────────────

    def archive_cold(
        self,
        *,
        after_days: int | None = None,
        limit: int | None = None,
        today: dt.date | None = None,
    ) -> TieringReport:
        report = self.tiering.archive_cold(after_days=after_days, limit=limit, today=today)
        self.write_data_map()
        return report

    def freeze_snapshot(
        self,
        name: str,
        *,
        dataset_id: str,
        start: dt.date | None = None,
        end: dt.date | None = None,
        basis: PriceBasis = PriceBasis.SPLIT_ONLY,
        require_coverage: bool = True,
    ) -> FrozenSnapshot:
        return self.snapshots.freeze(
            name,
            dataset_id=dataset_id,
            start=start,
            end=end,
            basis=basis,
            require_coverage=require_coverage,
        )

    def load_snapshot(self, name: str) -> tuple[pa.Table, dict[str, Any]]:
        return self.snapshots.load(name)

    # ── Consolidation, Deduplication & Legacy Adoption ───────────────────

    def consolidate(
        self,
        *,
        dataset_ids: Sequence[str],
        target_source: str,
        natural_key: Sequence[str],
        value_cols: Sequence[str],
        date_col: str,
        dry_run: bool = True,
    ) -> ConsolidationReport:
        rep = self.consolidation.consolidate(
            dataset_ids=dataset_ids,
            target_source=target_source,
            natural_key=natural_key,
            value_cols=value_cols,
            date_col=date_col,
            dry_run=dry_run,
        )
        if not dry_run:
            self.write_data_map()
        return rep

    def retire_legacy(
        self, manifest_path: Path | str, *, confirm_delete: bool = False
    ) -> RetireReport:
        return self.consolidation.retire_from_manifest(manifest_path, confirm_delete=confirm_delete)

    def adopt_eodhd_receipts(
        self, items: Sequence[tuple[Path | str, str, str, dt.datetime]]
    ) -> AdoptReport:
        rep = adopt_eodhd_receipts(self.db, self.pipeline, items)
        self.write_data_map()
        return rep
