"""Tests for Tessera v0.5 storage core: SQLite WAL, Parquet, DuckDB query, tiering, snapshots."""

from __future__ import annotations

import datetime as dt
from pathlib import Path

import pyarrow as pa
import pytest

from tessera.config import init_home
from tessera.errors import (
    ArchiveOfflineError,
    IncompleteCoverageError,
    QuotaExceededError,
    SnapshotIntegrityError,
)
from tessera.models import (
    AssetClass,
    ChangeType,
    CorporateAction,
    DataModel,
    Dataset,
    Interval,
    ParseStatus,
    PriceBasis,
    QuarantineRow,
    Receipt,
    StorageTier,
    make_dataset_id,
)
from tessera.models.schemas import OPTION_CHAINS_SCHEMA
from tessera.storage import (
    CatalogDB,
    SnapshotManager,
    TieringManager,
    read_dataset,
    stream_parquet,
    write_parquet_atomic,
)


def _sample_dataset(symbol: str = "NVDA.US", calendar: str | None = "XNYS") -> Dataset:
    return Dataset(
        dataset_id=make_dataset_id(
            "eodhd", DataModel.DAILY_BARS, Interval.D1, AssetClass.EQUITY, symbol
        ),
        source="eodhd",
        symbol=symbol,
        asset_class=AssetClass.EQUITY,
        model=DataModel.DAILY_BARS,
        interval=Interval.D1,
        basis=PriceBasis.RAW,
        calendar=calendar,
        currency="USD",
    )


def _sample_receipt(receipt_id: str, captured_at: dt.datetime) -> Receipt:
    return Receipt(
        receipt_id=receipt_id,
        source="eodhd",
        endpoint="eod",
        request_key="NVDA.US:2024",
        captured_at=captured_at,
        http_status=200,
        sha256="a" * 64,
        body_bytes=512,
        file_path=f"receipts/eodhd/eod/2024/06/{receipt_id}.gz",
        parse_status=ParseStatus.OK,
    )


class TestWarmDBAndChangeAudit:
    """EC-01, EC-04, EC-07, EC-08: SQLite WAL, change audit, quarantine, quota."""

    def test_upsert_daily_bars_logs_provider_correction_in_audit(self, tmp_path: Path) -> None:
        cfg = init_home(tmp_path / "home")
        db = CatalogDB(cfg.catalog_path)
        ds = _sample_dataset()
        db.upsert_dataset(ds)

        t1 = dt.datetime(2024, 6, 11, 6, 0, tzinfo=dt.UTC)
        t2 = dt.datetime(2024, 6, 12, 6, 0, tzinfo=dt.UTC)
        db.record_receipt(_sample_receipt("r1", t1))
        db.record_receipt(_sample_receipt("r2", t2))

        db.upsert_daily_bars(
            ds.dataset_id,
            [
                {
                    "session": dt.date(2024, 6, 10),
                    "open": 120.0,
                    "high": 122.0,
                    "low": 119.0,
                    "close": 121.0,
                    "volume": 35_000_000.0,
                    "adjusted_close": 121.0,
                    "volume_split_adjusted": True,
                    "receipt_id": "r1",
                    "captured_at": t1,
                }
            ],
        )
        # Re-ingest same session with a provider volume & close correction
        changes = db.upsert_daily_bars(
            ds.dataset_id,
            [
                {
                    "session": dt.date(2024, 6, 10),
                    "open": 120.0,
                    "high": 122.0,
                    "low": 119.0,
                    "close": 121.79,
                    "volume": 36_500_000.0,
                    "adjusted_close": 121.79,
                    "volume_split_adjusted": True,
                    "receipt_id": "r2",
                    "captured_at": t2,
                }
            ],
        )
        assert len(changes) == 3  # close, volume, adjusted_close
        audit = db.get_changes(ds.dataset_id)
        by_field = {c.field_name: c for c in audit}
        assert by_field["close"].change_type == ChangeType.CORRECTION
        assert by_field["close"].old_value == "121.0"
        assert by_field["close"].new_value == "121.79"
        assert by_field["close"].old_receipt_id == "r1"
        assert by_field["close"].new_receipt_id == "r2"

        # FTS5 search finds the dataset immediately
        hits = db.search_catalog("NVDA", model=DataModel.DAILY_BARS)
        assert [h.dataset_id for h in hits] == [ds.dataset_id]
        assert hits[0].row_count == 1
        assert hits[0].first_date == dt.date(2024, 6, 10)
        db.close()

    def test_quarantine_rows_persisted_without_corrupting_series(self, tmp_path: Path) -> None:
        cfg = init_home(tmp_path / "home")
        db = CatalogDB(cfg.catalog_path)
        t1 = dt.datetime(2024, 6, 11, 6, 0, tzinfo=dt.UTC)
        db.record_receipt(_sample_receipt("r-bad", t1))
        db.record_quarantine_rows(
            [
                QuarantineRow(
                    receipt_id="r-bad",
                    dataset_id="eodhd:daily_bars:1d:equity:NVDA.US",
                    row_index=3,
                    record_date=dt.date(2024, 6, 10),
                    reason="all_zero_ohlc",
                    raw_snippet='{"open":0,"high":0,"low":0,"close":0}',
                    recorded_at=t1,
                )
            ]
        )
        rows = db.get_quarantine_rows("r-bad")
        assert len(rows) == 1
        assert rows[0].reason == "all_zero_ohlc"
        db.close()

    def test_quota_enforces_daily_and_provider_observation_without_undercount(
        self, tmp_path: Path
    ) -> None:
        cfg = init_home(tmp_path / "home")
        db = CatalogDB(cfg.catalog_path)
        now = dt.datetime(2024, 6, 11, 10, 0, tzinfo=dt.UTC)

        # Reserve 30 units locally
        db.reserve_quota("eodhd", 30, daily_limit=100, per_minute_limit=1000, now_utc=now)
        # Provider reports 85 already used today (e.g. from another script)
        db.record_quota_observation("eodhd", observed_units=85, now_utc=now)
        assert db.quota_used_today("eodhd", now_utc=now) == 85

        # 15 more should succeed (total 100), 1 more must raise QuotaExceededError
        db.reserve_quota("eodhd", 15, daily_limit=100, per_minute_limit=1000, now_utc=now)
        with pytest.raises(QuotaExceededError):
            db.reserve_quota("eodhd", 1, daily_limit=100, per_minute_limit=1000, now_utc=now)
        db.close()


class TestTieringUnifiedReadAndSnapshots:
    """Seq 2, Seq 3, Seq 5, EC-02, EC-07, EC-10, EC-12."""

    def _seed_two_years(self, db: CatalogDB) -> Dataset:
        ds = _sample_dataset("NVDA.US", calendar="XNYS")
        db.upsert_dataset(ds)
        t_cap = dt.datetime(2025, 1, 5, 6, 0, tzinfo=dt.UTC)
        db.record_receipt(_sample_receipt("r-hist", t_cap))
        db.upsert_daily_bars(
            ds.dataset_id,
            [
                {
                    "session": dt.date(2024, 6, 7),
                    "open": 1200.0,
                    "high": 1220.0,
                    "low": 1190.0,
                    "close": 1208.8,
                    "volume": 40_000_000.0,
                    "adjusted_close": 120.88,
                    "volume_split_adjusted": False,
                    "receipt_id": "r-hist",
                    "captured_at": t_cap,
                },
                {
                    "session": dt.date(2024, 6, 10),
                    "open": 120.0,
                    "high": 122.0,
                    "low": 119.0,
                    "close": 121.79,
                    "volume": 35_000_000.0,
                    "adjusted_close": 121.79,
                    "volume_split_adjusted": False,
                    "receipt_id": "r-hist",
                    "captured_at": t_cap,
                },
                {
                    "session": dt.date(2025, 1, 2),
                    "open": 135.0,
                    "high": 138.0,
                    "low": 134.0,
                    "close": 137.5,
                    "volume": 30_000_000.0,
                    "adjusted_close": 137.5,
                    "volume_split_adjusted": False,
                    "receipt_id": "r-hist",
                    "captured_at": t_cap,
                },
            ],
        )
        # Add companion split event
        splits_ds = Dataset(
            dataset_id=make_dataset_id(
                "eodhd", DataModel.CORPORATE_ACTIONS, Interval.EVENT, AssetClass.EQUITY, "NVDA.US"
            ),
            source="eodhd",
            symbol="NVDA.US",
            asset_class=AssetClass.EQUITY,
            model=DataModel.CORPORATE_ACTIONS,
            interval=Interval.EVENT,
            basis=PriceBasis.NONE,
        )
        db.upsert_dataset(splits_ds)
        db.upsert_corporate_actions(
            splits_ds.dataset_id,
            [
                CorporateAction(
                    dataset_id=splits_ds.dataset_id,
                    event_key="split:2024-06-10:10/1",
                    action_type="split",
                    ex_date=dt.date(2024, 6, 10),
                    ratio_num=10,
                    ratio_den=1,
                    receipt_id="r-hist",
                    captured_at=t_cap,
                )
            ],
        )
        return ds

    def test_tiering_archives_completed_year_and_unified_read_spans_cold_and_warm(
        self, tmp_path: Path
    ) -> None:
        cfg = init_home(tmp_path / "home", archive_root=tmp_path / "archive")
        db = CatalogDB(cfg.catalog_path)
        ds = self._seed_two_years(db)

        tier = TieringManager(db, cfg)
        report = tier.archive_cold(today=dt.date(2025, 4, 15))
        assert report.moved == 1  # 2024 moved to cold Parquet; 2025 stays warm
        assert report.errors == []
        # Ensure ZERO persistent .duckdb files were created anywhere (EC-07)
        assert list(tmp_path.rglob("*.duckdb*")) == []

        # Unified read spanning 2024 (cold Parquet) + 2025 (warm DB) with split_only basis
        res = read_dataset(
            db,
            cfg,
            ds.dataset_id,
            start=dt.date(2024, 6, 7),
            end=dt.date(2025, 1, 2),
            basis=PriceBasis.SPLIT_ONLY,
        )
        assert StorageTier.COLD_PARQUET in res.tiers_read
        assert StorageTier.WARM_DB in res.tiers_read
        rows = res.table.to_pylist()
        assert [r["session"] for r in rows] == [
            dt.date(2024, 6, 7),
            dt.date(2024, 6, 10),
            dt.date(2025, 1, 2),
        ]
        assert rows[0]["close"] == pytest.approx(120.88)  # split-adjusted from cold Parquet!
        assert len(res.applied_splits) == 1
        assert res.applied_splits[0].ex_date == dt.date(2024, 6, 10)

        # require_coverage=True fails loudly because sessions between June 10 and Jan 2 are missing
        with pytest.raises(IncompleteCoverageError) as exc_info:
            read_dataset(
                db,
                cfg,
                ds.dataset_id,
                start=dt.date(2024, 6, 7),
                end=dt.date(2024, 6, 12),
                require_coverage=True,
            )
        assert dt.date(2024, 6, 11) in exc_info.value.missing_sessions

        # Rewarm restores 2024 back to warm DB cleanly
        rewarmed = tier.rewarm(ds.dataset_id, 2024)
        assert rewarmed == 2
        db.close()

    def test_tiering_preserves_warm_db_if_archive_offline(self, tmp_path: Path) -> None:
        cfg = init_home(tmp_path / "home", archive_root=tmp_path / "archive")
        db = CatalogDB(cfg.catalog_path)
        ds = self._seed_two_years(db)
        # Simulate unmounted archive SSD
        cfg.archive_root.rmdir()

        tier = TieringManager(db, cfg)
        with pytest.raises(ArchiveOfflineError):
            tier.archive_cold(today=dt.date(2025, 4, 15))

        # Warm DB rows must still be 100% intact (EC-12)
        res = read_dataset(db, cfg, ds.dataset_id)
        assert res.table.num_rows == 3
        db.close()

    def test_frozen_snapshot_survives_later_corrections_and_detects_tampering(
        self, tmp_path: Path
    ) -> None:
        cfg = init_home(tmp_path / "home", archive_root=tmp_path / "archive")
        db = CatalogDB(cfg.catalog_path)
        ds = self._seed_two_years(db)

        snaps = SnapshotManager(db, cfg)
        frozen = snaps.freeze(
            "nvda_2024_jun",
            dataset_id=ds.dataset_id,
            start=dt.date(2024, 6, 7),
            end=dt.date(2024, 6, 10),
            basis=PriceBasis.SPLIT_ONLY,
            require_coverage=True,
        )
        assert frozen.row_count == 2

        # Later provider correction mutates the warm DB
        t_later = dt.datetime(2025, 2, 1, 6, 0, tzinfo=dt.UTC)
        db.record_receipt(_sample_receipt("r-corr", t_later))
        db.upsert_daily_bars(
            ds.dataset_id,
            [
                {
                    "session": dt.date(2024, 6, 10),
                    "open": 120.0,
                    "high": 122.0,
                    "low": 119.0,
                    "close": 999.0,
                    "volume": 35_000_000.0,
                    "adjusted_close": 999.0,
                    "volume_split_adjusted": False,
                    "receipt_id": "r-corr",
                    "captured_at": t_later,
                }
            ],
        )

        # Frozen snapshot still returns exact original value (121.79, not 999.0)
        table, manifest = snaps.load("nvda_2024_jun")
        assert table.to_pylist()[1]["close"] == pytest.approx(121.79)
        assert manifest["basis"] == "split_only"
        assert len(manifest["applied_splits"]) == 1

        # Tampering with snapshot Parquet triggers SnapshotIntegrityError
        Path(frozen.parquet_path).write_bytes(b"corrupted")
        with pytest.raises(SnapshotIntegrityError):
            snaps.load("nvda_2024_jun")
        db.close()

    def test_stream_parquet_yields_bounded_batches_with_filter(self, tmp_path: Path) -> None:
        # Simulate option chain Parquet file streamed via in-memory DuckDB (EC-10)
        n = 500
        ts = [
            dt.datetime(2024, 6, 10, 14, 0, tzinfo=dt.UTC) + dt.timedelta(seconds=i)
            for i in range(n)
        ]
        tbl = pa.table(
            {
                "timestamp": ts,
                "underlying": ["SPX" if i % 2 == 0 else "NDX" for i in range(n)],
                "expiration": [dt.date(2024, 6, 21)] * n,
                "strike": [5300.0 + (i % 10) * 5.0 for i in range(n)],
                "right": ["C" if i % 2 == 0 else "P" for i in range(n)],
                "bid": [10.0] * n,
                "ask": [10.5] * n,
                "last": [10.2] * n,
                "volume": [100.0] * n,
                "open_interest": [1000.0] * n,
                "iv": [0.15] * n,
                "delta": [0.5] * n,
                "underlying_price": [5350.0] * n,
            },
            schema=OPTION_CHAINS_SCHEMA,
        )
        pq_path = tmp_path / "chains.parquet"
        write_parquet_atomic(tbl, pq_path, metadata={"tessera.source": "massive"})

        batches = list(
            stream_parquet(
                [pq_path],
                symbol="SPX",
                symbol_col="underlying",
                columns=("timestamp", "underlying", "strike"),
                batch_size=64,
            )
        )
        total = sum(b.num_rows for b in batches)
        assert total == 250
        assert len(batches) >= 2
        assert batches[0].schema.names == ["timestamp", "underlying", "strike"]
