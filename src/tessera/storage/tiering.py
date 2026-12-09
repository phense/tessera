"""Automatic Warm DB -> Cold Parquet tiering with DuckDB readback verification (Seq 3, EC-12)."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import pyarrow as pa

from tessera.config import TesseraConfig, probe_path_accessible
from tessera.errors import StorageError
from tessera.models import (
    DAILY_BARS_SCHEMA,
    ChangeType,
    DataModel,
    StorageTier,
)
from tessera.storage.db import CatalogDB
from tessera.storage.parquet import canonical_parquet_path, write_parquet_atomic
from tessera.storage.query import parquet_fingerprint, query_parquet, table_fingerprint

__all__ = ["TieringManager", "TieringReport"]


@dataclass(slots=True)
class TieringReport:
    """Outcome summary of an archive_cold run."""

    moved: int = 0
    skipped: int = 0
    errors: list[str] = field(default_factory=list)


class TieringManager:
    """Moves completed/idle warm daily partitions to verified Parquet and supports rewarming."""

    def __init__(self, db: CatalogDB, config: TesseraConfig) -> None:
        self.db = db
        self.config = config

    def archive_cold(
        self,
        *,
        after_days: int | None = None,
        limit: int | None = None,
        today: dt.date | None = None,
    ) -> TieringReport:
        """Archive eligible warm daily_bars year partitions into verified Parquet (EC-12).

        Strict order:
        1. Probe archive_root accessibility (raises ArchiveOfflineError if unmounted).
        2. Write year rows to canonical Parquet via atomic temp+replace.
        3. Verify readback through in-memory DuckDB (row count + date bounds + value checksum).
        4. In ONE SQLite BEGIN IMMEDIATE transaction: register cold partition, delete warm rows,
           log archive_move in data_changes, refresh dataset stats.
        """
        probe_path_accessible(self.config.archive_root, timeout_s=self.config.mount_probe_timeout_s)
        ref_today = today or dt.datetime.now(dt.UTC).date()
        idle_days = after_days if after_days is not None else self.config.tiering.archive_after_days
        max_moves = limit if limit is not None else self.config.tiering.batch_limit
        idle_cutoff = dt.datetime.combine(
            ref_today - dt.timedelta(days=idle_days), dt.time.min, tzinfo=dt.UTC
        )
        report = TieringReport()

        with self.db.read() as conn:
            candidates = conn.execute(
                """
                SELECT d.dataset_id, d.source, d.symbol, d.asset_class, d.pin_warm,
                       d.last_accessed_at, substr(b.session, 1, 4) AS yr
                FROM datasets d
                JOIN daily_bars_warm b ON b.dataset_id = d.dataset_id
                WHERE d.model = 'daily_bars' AND d.pin_warm = 0
                GROUP BY d.dataset_id, yr
                ORDER BY yr, d.dataset_id
                """
            ).fetchall()

        for cand in candidates:
            if report.moved >= max_moves:
                break
            year = int(cand["yr"])
            last_acc_str = cand["last_accessed_at"]
            last_acc = dt.datetime.fromisoformat(last_acc_str) if last_acc_str else None
            # Eligible if year is completed (< current year) OR idle beyond archive_after_days
            is_completed_year = year < ref_today.year
            is_idle = last_acc is not None and last_acc < idle_cutoff
            if not (is_completed_year or is_idle):
                report.skipped += 1
                continue

            dataset_id = str(cand["dataset_id"])
            ds = self.db.get_dataset(dataset_id)
            if ds is None:
                continue

            try:
                self._archive_one_year(dataset_id, ds, year)
                report.moved += 1
            except Exception as exc:
                report.errors.append(f"{dataset_id}:{year}: {exc}")

        return report

    def _archive_one_year(self, dataset_id: str, ds: Any, year: int) -> None:
        y_start = f"{year:04d}-01-01"
        y_end = f"{year:04d}-12-31"
        with self.db.read() as conn:
            rows = conn.execute(
                """
                SELECT * FROM daily_bars_warm
                WHERE dataset_id = ? AND session BETWEEN ? AND ?
                ORDER BY session
                """,
                (dataset_id, y_start, y_end),
            ).fetchall()
        if not rows:
            return

        warm_tbl = pa.table(
            {
                "session": [dt.date.fromisoformat(r["session"]) for r in rows],
                "open": [float(r["open"]) for r in rows],
                "high": [float(r["high"]) for r in rows],
                "low": [float(r["low"]) for r in rows],
                "close": [float(r["close"]) for r in rows],
                "volume": [float(r["volume"]) for r in rows],
                "adjusted_close": [
                    None if r["adjusted_close"] is None else float(r["adjusted_close"])
                    for r in rows
                ],
                "volume_split_adjusted": [bool(r["volume_split_adjusted"]) for r in rows],
                "receipt_id": [str(r["receipt_id"]) for r in rows],
                "captured_at": [dt.datetime.fromisoformat(r["captured_at"]) for r in rows],
            },
            schema=DAILY_BARS_SCHEMA,
        )

        # If a cold partition already exists for this year (e.g. partial prior archive), merge it
        existing_cold = self.db.get_partitions(dataset_id, tier=StorageTier.COLD_PARQUET)
        target_path = canonical_parquet_path(
            self.config.archive_root,
            model=DataModel.DAILY_BARS,
            source=ds.source,
            asset_class=ds.asset_class,
            symbol=ds.symbol,
            year=year,
        )
        prior_match = next((p for p in existing_cold if p.partition_key == f"{year:04d}"), None)
        if prior_match is not None and prior_match.file_path:
            prior_path = Path(prior_match.file_path)
            if not prior_path.is_absolute():
                prior_path = self.config.archive_root / prior_path
            if prior_path.is_file():
                cold_tbl = query_parquet([prior_path], order_by="session")
                by_day = {r["session"]: r for r in cold_tbl.to_pylist()}
                for r in warm_tbl.to_pylist():
                    by_day[r["session"]] = r
                merged = [by_day[k] for k in sorted(by_day)]
                warm_tbl = pa.table(
                    {name: [r[name] for r in merged] for name in DAILY_BARS_SCHEMA.names},
                    schema=DAILY_BARS_SCHEMA,
                )

        expected_fp = table_fingerprint(warm_tbl, date_col="session")
        _, file_sha, row_count = write_parquet_atomic(
            warm_tbl,
            target_path,
            metadata={
                "tessera.dataset_id": dataset_id,
                "tessera.source": ds.source,
                "tessera.model": ds.model.value,
                "tessera.basis": ds.basis.value,
            },
        )

        # Readback verification via in-memory DuckDB BEFORE touching warm DB (EC-12)
        actual_fp = parquet_fingerprint(target_path, date_col="session")
        if actual_fp != expected_fp:
            raise StorageError(
                f"Archive readback verification mismatch for {dataset_id} {year}: "
                f"expected {expected_fp}, got {actual_fp}"
            )

        rel_path = str(target_path.relative_to(self.config.archive_root))
        now_iso = dt.datetime.now(dt.UTC).isoformat()
        with self.db.write() as conn:
            conn.execute(
                """
                INSERT INTO partition_locations (
                    dataset_id, tier, partition_key, file_path, file_sha256,
                    min_date, max_date, row_count, status, verified_at
                ) VALUES (?, 'cold_parquet', ?, ?, ?, ?, ?, ?, 'active', ?)
                ON CONFLICT(dataset_id, tier, partition_key) DO UPDATE SET
                    file_path = excluded.file_path,
                    file_sha256 = excluded.file_sha256,
                    min_date = excluded.min_date,
                    max_date = excluded.max_date,
                    row_count = excluded.row_count,
                    status = 'active',
                    verified_at = excluded.verified_at
                """,
                (
                    dataset_id,
                    f"{year:04d}",
                    rel_path,
                    file_sha,
                    expected_fp.min_date.isoformat() if expected_fp.min_date else None,
                    expected_fp.max_date.isoformat() if expected_fp.max_date else None,
                    row_count,
                    now_iso,
                ),
            )
            conn.execute(
                "DELETE FROM daily_bars_warm WHERE dataset_id = ? AND session BETWEEN ? AND ?",
                (dataset_id, y_start, y_end),
            )
            conn.execute(
                """
                INSERT INTO data_changes (
                    dataset_id, record_key, change_type, field_name,
                    old_value, new_value, old_receipt_id, new_receipt_id,
                    reason, recorded_at
                ) VALUES (?, ?, ?, 'storage_tier', 'warm_db', 'cold_parquet', NULL, ?, ?, ?)
                """,
                (
                    dataset_id,
                    f"{year:04d}",
                    ChangeType.ARCHIVE_MOVE.value,
                    file_sha[:16],
                    f"archived {row_count} rows to {rel_path}",
                    now_iso,
                ),
            )
            self.db.refresh_dataset_stats(conn, dataset_id)

    def rewarm(self, dataset_id: str, year: int) -> int:
        """Load a cold Parquet year partition back into the warm DB (Seq 3 / State 1)."""
        probe_path_accessible(self.config.archive_root, timeout_s=self.config.mount_probe_timeout_s)
        parts = self.db.get_partitions(dataset_id, tier=StorageTier.COLD_PARQUET)
        match = next((p for p in parts if p.partition_key == f"{year:04d}"), None)
        if match is None or not match.file_path:
            return 0
        fpath = Path(match.file_path)
        if not fpath.is_absolute():
            fpath = self.config.archive_root / fpath
        tbl = query_parquet([fpath], order_by="session")
        rows = tbl.to_pylist()
        if not rows:
            return 0
        self.db.upsert_daily_bars(dataset_id, rows)
        return len(rows)
