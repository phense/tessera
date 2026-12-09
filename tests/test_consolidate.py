"""Phase 4 tests: DuckDB consolidation, dedup, conflict report, retirement & EODHD adopt."""

from __future__ import annotations

import datetime as dt
import gzip
import json
from pathlib import Path

import pyarrow as pa
import pytest

from tessera.api import Tessera
from tessera.cli import main as cli_main
from tessera.config import init_home
from tessera.errors import StorageError
from tessera.models import AssetClass, DataModel, Interval, PriceBasis, StorageTier
from tessera.models.schemas import OPTION_CHAINS_SCHEMA
from tessera.storage.parquet import write_parquet_atomic


def _option_table(rows: list[tuple[dt.datetime, float, float, float]]) -> pa.Table:
    return pa.table(
        {
            "timestamp": [r[0] for r in rows],
            "underlying": ["SPX"] * len(rows),
            "expiration": [dt.date(2024, 6, 21)] * len(rows),
            "strike": [r[1] for r in rows],
            "right": ["C"] * len(rows),
            "bid": [r[2] for r in rows],
            "ask": [r[3] for r in rows],
            "last": [r[2] + 0.1 for r in rows],
            "volume": [50.0] * len(rows),
            "open_interest": [500.0] * len(rows),
            "iv": [0.15] * len(rows),
            "delta": [0.5] * len(rows),
            "underlying_price": [5350.0] * len(rows),
        },
        schema=OPTION_CHAINS_SCHEMA,
    )


class TestConsolidationAndDeduplication:
    """UML Seq 4 Stage 2 & EC-11."""

    def test_dry_run_and_apply_deduplicate_surface_conflicts_and_protect_legacy_until_confirmed(
        self, tmp_path: Path
    ) -> None:
        home = tmp_path / "home"
        archive = tmp_path / "archive"
        init_home(home, archive_root=archive)
        app = Tessera.open(home)

        t1 = dt.datetime(2024, 6, 10, 14, 0, tzinfo=dt.UTC)
        t2 = dt.datetime(2024, 6, 10, 14, 2, tzinfo=dt.UTC)
        t3 = dt.datetime(2024, 6, 10, 14, 4, tzinfo=dt.UTC)

        # Legacy A (higher priority): t1 (exact dup), t2 (conflict: bid=10.0), t3 (unique to A)
        dir_a = tmp_path / "spx_wide"
        file_a = dir_a / "spx_2024_06.parquet"
        write_parquet_atomic(
            _option_table(
                [(t1, 5350.0, 9.5, 9.7), (t2, 5350.0, 10.0, 10.2), (t3, 5350.0, 10.5, 10.7)]
            ),
            file_a,
        )

        # Legacy B (lower priority): t1 (exact dup), t2 (conflict: bid=99.0!)
        dir_b = tmp_path / "index_intraday"
        file_b = dir_b / "spx_2024_06.parquet"
        write_parquet_atomic(
            _option_table([(t1, 5350.0, 9.5, 9.7), (t2, 5350.0, 99.0, 99.2)]),
            file_b,
        )

        app.register_legacy(
            dir_a,
            kind="parquet_dir",
            source="spx_wide",
            model=DataModel.OPTION_CHAINS,
            interval=Interval.M2,
            asset_class=AssetClass.OPTION,
            symbol_col="underlying",
            date_col="timestamp",
        )
        app.register_legacy(
            dir_b,
            kind="parquet_dir",
            source="index_intraday",
            model=DataModel.OPTION_CHAINS,
            interval=Interval.M2,
            asset_class=AssetClass.OPTION,
            symbol_col="underlying",
            date_col="timestamp",
        )

        ds_a = "spx_wide:option_chains:2min:option:SPX"
        ds_b = "index_intraday:option_chains:2min:option:SPX"

        # 1. Dry-run reports exact duplicates and conflicts without writing anything
        dry = app.consolidate(
            dataset_ids=[ds_a, ds_b],
            target_source="massive",
            natural_key=("timestamp", "expiration", "strike", "right"),
            value_cols=("bid", "ask"),
            date_col="timestamp",
            dry_run=True,
        )
        assert dry.dry_run is True
        assert dry.input_rows == 5
        assert dry.unique_rows == 3
        assert dry.exact_duplicates == 1
        assert dry.conflict_count == 1
        assert dry.retirement_manifest_path is None
        assert file_a.exists() and file_b.exists()

        # 2. Apply writes verified canonical Parquet + retirement manifest, NEVER deletes legacy yet
        applied = app.consolidate(
            dataset_ids=[ds_a, ds_b],
            target_source="massive",
            natural_key=("timestamp", "expiration", "strike", "right"),
            value_cols=("bid", "ask"),
            date_col="timestamp",
            dry_run=False,
        )
        assert applied.dry_run is False
        assert applied.verified is True
        assert applied.unique_rows == 3
        assert applied.retirement_manifest_path is not None
        manifest_path = Path(applied.retirement_manifest_path)
        assert manifest_path.is_file()
        assert file_a.exists() and file_b.exists()  # Still untouched!

        # Canonical dataset is registered in catalog as COLD_PARQUET and priority winner (10.0) won
        canon = app.db.get_dataset(applied.target_dataset_id)
        assert canon is not None
        assert canon.storage_tier == StorageTier.COLD_PARQUET
        assert canon.row_count == 3
        parts = app.db.get_partitions(applied.target_dataset_id, tier=StorageTier.COLD_PARQUET)
        assert len(parts) == 1
        canon_file = archive / str(parts[0].file_path)
        batches = list(app.stream_files([canon_file]))
        by_ts = {r["timestamp"]: r["bid"] for r in batches[0].to_pylist()}
        assert by_ts[t2] == pytest.approx(10.0)  # spx_wide won over index_intraday's 99.0

        # 3. Retire without confirm_delete=True does NOT delete legacy files
        preview = app.retire_legacy(manifest_path, confirm_delete=False)
        assert preview.deleted == 0
        assert file_a.exists() and file_b.exists()

        # 4. Retire WITH confirm_delete=True verifies canonical SHA-256 first, then removes legacy
        deleted = app.retire_legacy(manifest_path, confirm_delete=True)
        assert deleted.deleted == 2
        assert not file_a.exists() and not file_b.exists()
        assert canon_file.exists()
        app.close()

    def test_retire_refuses_delete_if_canonical_parquet_corrupted(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        archive = tmp_path / "archive"
        init_home(home, archive_root=archive)
        app = Tessera.open(home)

        t1 = dt.datetime(2024, 6, 10, 14, 0, tzinfo=dt.UTC)
        dir_a = tmp_path / "legacy_a"
        file_a = dir_a / "spx.parquet"
        write_parquet_atomic(_option_table([(t1, 5350.0, 9.5, 9.7)]), file_a)
        app.register_legacy(
            dir_a,
            kind="parquet_dir",
            source="legacy_a",
            model=DataModel.OPTION_CHAINS,
            interval=Interval.M2,
            asset_class=AssetClass.OPTION,
            symbol_col="underlying",
            date_col="timestamp",
        )
        applied = app.consolidate(
            dataset_ids=["legacy_a:option_chains:2min:option:SPX"],
            target_source="massive",
            natural_key=("timestamp", "expiration", "strike", "right"),
            value_cols=("bid", "ask"),
            date_col="timestamp",
            dry_run=False,
        )
        assert applied.retirement_manifest_path is not None
        # Corrupt the canonical output file
        parts = app.db.get_partitions(applied.target_dataset_id, tier=StorageTier.COLD_PARQUET)
        (archive / str(parts[0].file_path)).write_bytes(b"corrupted")

        with pytest.raises(StorageError):
            app.retire_legacy(Path(applied.retirement_manifest_path), confirm_delete=True)
        # Legacy file MUST still exist because canonical verification failed!
        assert file_a.exists()
        app.close()

    def test_hive_partitioned_legacy_scan_and_consolidate(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        archive = tmp_path / "archive"
        init_home(home, archive_root=archive)
        app = Tessera.open(home)

        def _hive_chain(rows: list[tuple[str, float, str, float, float, str]]) -> pa.Table:
            return pa.table(
                {
                    "expiration": pa.array([r[0] for r in rows], type=pa.string()),
                    "strike": pa.array([r[1] for r in rows], type=pa.float64()),
                    "call_put": pa.array([r[2] for r in rows], type=pa.string()),
                    "bid": pa.array([r[3] for r in rows], type=pa.float64()),
                    "ask": pa.array([r[4] for r in rows], type=pa.float64()),
                    "snapshot": pa.array([r[5] for r in rows], type=pa.string()),
                }
            )

        dir_a = tmp_path / "spx_narrow"
        dir_b = tmp_path / "spx_wide"
        f_a = dir_a / "chains" / "date=2024-06-10" / "symbol=SPX" / "w0_0.parquet"
        f_b = dir_b / "chains" / "date=2024-06-10" / "symbol=SPX" / "w0_0.parquet"
        write_parquet_atomic(
            _hive_chain(
                [
                    ("2024-06-10", 5350.0, "C", 10.0, 10.2, "10:00"),
                    ("2024-06-10", 5355.0, "C", 7.0, 7.2, "10:00"),
                ]
            ),
            f_a,
        )
        write_parquet_atomic(
            _hive_chain(
                [
                    ("2024-06-10", 5350.0, "C", 10.0, 10.2, "10:00"),  # exact dup
                    ("2024-06-10", 5355.0, "C", 7.1, 7.3, "10:00"),  # value conflict
                    ("2024-06-10", 5360.0, "C", 4.5, 4.7, "10:00"),  # unique to wide
                ]
            ),
            f_b,
        )

        r_a = app.register_legacy(
            dir_a,
            kind="parquet_dir",
            source="spx_narrow",
            model=DataModel.OPTION_CHAINS,
            interval=Interval.M2,
            asset_class=AssetClass.OPTION,
        )
        r_b = app.register_legacy(
            dir_b,
            kind="parquet_dir",
            source="spx_wide",
            model=DataModel.OPTION_CHAINS,
            interval=Interval.M2,
            asset_class=AssetClass.OPTION,
        )
        assert r_a.datasets_found == 1 and r_b.datasets_found == 1
        # Must extract symbol='SPX' and date='2024-06-10' from Hive folders, NOT 'w0_0'
        ds_a = app.db.get_dataset("spx_narrow:option_chains:2min:option:SPX")
        assert ds_a is not None
        assert ds_a.first_date == dt.date(2024, 6, 10)
        assert ds_a.last_date == dt.date(2024, 6, 10)
        assert ds_a.row_count == 2

        overlaps = app.overlaps()
        assert len(overlaps) == 1
        assert overlaps[0].symbol == "SPX"

        report = app.consolidate(
            dataset_ids=[
                "spx_wide:option_chains:2min:option:SPX",
                "spx_narrow:option_chains:2min:option:SPX",
            ],
            target_source="massive",
            natural_key=("date", "symbol", "expiration", "strike", "call_put", "snapshot"),
            value_cols=("bid", "ask"),
            date_col="date",
            dry_run=True,
        )
        assert report.input_rows == 5
        assert report.unique_rows == 3
        assert report.exact_duplicates == 1
        assert report.conflict_count == 1
        app.close()


class TestEodhdLegacyReceiptAdoption:
    """Offline adoption of existing EODHD .json.gz receipts with zero network calls."""

    def test_adopts_eodhd_gz_receipts_idempotently_and_quarantines_bad_rows(
        self, tmp_path: Path
    ) -> None:
        home = tmp_path / "home"
        init_home(home)
        app = Tessera.open(home)

        legacy_dir = tmp_path / "legacy_eodhd"
        legacy_dir.mkdir()
        eod_file = legacy_dir / "AAPL.US.eod.json.gz"
        eod_file.write_bytes(
            gzip.compress(
                json.dumps(
                    [
                        {
                            "date": "2024-06-07",
                            "open": 195.0,
                            "high": 197.0,
                            "low": 194.0,
                            "close": 196.5,
                            "adjusted_close": 196.0,
                            "volume": 50_000_000,
                        },
                        {
                            "date": "2024-06-10",
                            "open": 0.0,
                            "high": 0.0,
                            "low": 0.0,
                            "close": 0.0,
                            "volume": 0.0,
                        },
                    ]
                ).encode("utf-8")
            )
        )
        splits_file = legacy_dir / "AAPL.US.splits.json.gz"
        splits_file.write_bytes(
            gzip.compress(json.dumps([{"date": "2020-08-31", "split": "4/1"}]).encode("utf-8"))
        )

        r1 = app.adopt_eodhd_receipts(
            [
                (eod_file, "AAPL.US", "eod", dt.datetime(2024, 6, 11, 6, 0, tzinfo=dt.UTC)),
                (splits_file, "AAPL.US", "splits", dt.datetime(2024, 6, 11, 6, 0, tzinfo=dt.UTC)),
            ]
        )
        assert r1.adopted == 2
        assert r1.skipped_duplicate == 0
        assert r1.rows_written == 2  # 1 valid bar + 1 split
        assert r1.quarantined == 1  # all-zero OHLC bar quarantined

        # Re-running adoption on the same files is idempotent (0 duplicates)
        r2 = app.adopt_eodhd_receipts(
            [(eod_file, "AAPL.US", "eod", dt.datetime(2024, 6, 11, 6, 0, tzinfo=dt.UTC))]
        )
        assert r2.adopted == 0
        assert r2.skipped_duplicate == 1

        # Data is immediately readable via standard read API
        res = app.read("eodhd:daily_bars:1d:equity:AAPL.US", basis=PriceBasis.RAW)
        assert res.table.num_rows == 1
        assert res.table.to_pylist()[0]["close"] == pytest.approx(196.5)

        # CLI smoke check for consolidate --json
        assert cli_main(["--home", str(home), "overlaps", "--json"]) == 0
        app.close()

    def test_adopts_legacy_envelope_wrapped_eodhd_gz_receipts(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        init_home(home)
        app = Tessera.open(home)

        legacy_dir = tmp_path / "legacy_envelope"
        legacy_dir.mkdir()
        inner_body = json.dumps(
            [
                {
                    "date": "2024-06-07",
                    "open": 195.0,
                    "high": 197.0,
                    "low": 194.0,
                    "close": 196.5,
                    "adjusted_close": 196.0,
                    "volume": 50_000_000,
                }
            ]
        )
        envelope = {
            "body": inner_body,
            "metadata": {
                "captured_at": "2024-06-08T05:30:00+00:00",
                "endpoint": "eod/AAPL.US",
            },
        }
        env_file = legacy_dir / "abc123.json.gz"
        env_file.write_bytes(gzip.compress(json.dumps(envelope).encode("utf-8")))

        rep = app.adopt_eodhd_receipts(
            [(env_file, "AAPL.US", "eod", dt.datetime(2024, 6, 11, 6, 0, tzinfo=dt.UTC))]
        )
        assert rep.adopted == 1
        assert rep.rows_written == 1
        assert rep.quarantined == 0
        res = app.read("eodhd:daily_bars:1d:equity:AAPL.US", basis=PriceBasis.RAW)
        assert res.table.num_rows == 1
        assert res.table.to_pylist()[0]["close"] == pytest.approx(196.5)
        app.close()
