"""Tests for Tessera v0.6 read-only MCP server (tools, resource, bounds, and protocol)."""

from __future__ import annotations

import asyncio
import datetime as dt
import gzip
import json
from pathlib import Path

import pyarrow as pa
import pytest

from tessera import AssetClass, DataModel, Interval, PriceBasis, Tessera, init_home
from tessera.errors import DatasetNotFoundError, ValidationError
from tessera.mcp import TesseraMcpTools, create_mcp_server
from tessera.storage.parquet import write_parquet_atomic


def _seed_home(tmp_path: Path) -> Path:
    home = tmp_path / "mcp_home"
    archive = tmp_path / "mcp_archive"
    init_home(home, archive_root=archive)
    app = Tessera.open(home)

    # 1. Adopt synthetic EODHD daily bars + split for AAPL.US
    raw_dir = tmp_path / "eodhd_raw"
    raw_dir.mkdir()
    bars_gz = raw_dir / "aapl_eod.json.gz"
    bars_gz.write_bytes(
        gzip.compress(
            json.dumps(
                [
                    {
                        "date": "2020-08-28",
                        "open": 500.0,
                        "high": 505.0,
                        "low": 498.0,
                        "close": 500.0,
                        "adjusted_close": 125.0,
                        "volume": 40_000_000,
                    },
                    {
                        "date": "2020-08-31",
                        "open": 127.0,
                        "high": 131.0,
                        "low": 126.0,
                        "close": 129.0,
                        "adjusted_close": 129.0,
                        "volume": 50_000_000,
                    },
                    {
                        "date": "2024-06-10",
                        "open": 195.0,
                        "high": 198.0,
                        "low": 194.0,
                        "close": 196.5,
                        "adjusted_close": 196.5,
                        "volume": 45_000_000,
                    },
                ]
            ).encode("utf-8")
        )
    )
    splits_gz = raw_dir / "aapl_splits.json.gz"
    splits_gz.write_bytes(
        gzip.compress(json.dumps([{"date": "2020-08-31", "split": "4/1"}]).encode("utf-8"))
    )
    app.adopt_eodhd_receipts(
        [
            (bars_gz, "AAPL.US", "eod", dt.datetime(2024, 6, 11, 6, 0, tzinfo=dt.UTC)),
            (splits_gz, "AAPL.US", "splits", dt.datetime(2024, 6, 11, 6, 0, tzinfo=dt.UTC)),
        ]
    )

    # 2. Register and consolidate a Hive option chain into canonical Cold Parquet
    opt_dir = tmp_path / "opt_legacy"
    opt_file = opt_dir / "chains" / "date=2024-06-10" / "symbol=SPX" / "w0_0.parquet"
    write_parquet_atomic(
        pa.table(
            {
                "expiration": pa.array(
                    ["2024-06-10", "2024-06-10", "2024-06-10"], type=pa.string()
                ),
                "strike": pa.array([5350.0, 5355.0, 5360.0], type=pa.float64()),
                "call_put": pa.array(["C", "C", "C"], type=pa.string()),
                "bid": pa.array([10.0, 7.0, 4.5], type=pa.float64()),
                "ask": pa.array([10.2, 7.2, 4.7], type=pa.float64()),
                "snapshot": pa.array(["10:00", "10:00", "10:00"], type=pa.string()),
            }
        ),
        opt_file,
    )
    app.register_legacy(
        opt_dir,
        kind="parquet_dir",
        source="legacy_spx",
        model=DataModel.OPTION_CHAINS,
        interval=Interval.M2,
        asset_class=AssetClass.OPTION,
    )
    app.consolidate(
        dataset_ids=["legacy_spx:option_chains:2min:option:SPX"],
        target_source="massive",
        natural_key=("date", "symbol", "expiration", "strike", "call_put", "snapshot"),
        value_cols=("bid", "ask"),
        date_col="date",
        dry_run=False,
    )
    app.write_data_map()
    app.close()
    return home


class TestTesseraMcpServer:
    def test_all_read_only_tools_and_bounds(self, tmp_path: Path) -> None:
        home = _seed_home(tmp_path)
        tools = TesseraMcpTools(home=home)

        # Orientation & health
        dm = tools.data_map()
        assert "# Tessera Data Map" in dm
        where = tools.where()
        assert Path(where["data_home"]) == home.resolve()
        doc = tools.doctor()
        assert doc["ok"] is True
        assert doc["sqlite_integrity"] == "ok"

        # Find & describe
        found = tools.find("SPX", model="option_chains")
        assert found["count"] == 2
        desc = tools.describe("massive:option_chains:2min:option:SPX")
        assert desc["row_count"] == 3
        assert desc["partition_count"] == 1
        with pytest.raises(DatasetNotFoundError):
            tools.describe("missing:daily_bars:1d:equity:NOPE")

        # Unified read with split_only adjustment, tail=True, and truncation
        res = tools.read(
            "eodhd:daily_bars:1d:equity:AAPL.US",
            basis=PriceBasis.SPLIT_ONLY.value,
            limit=2,
            tail=True,
        )
        assert res["total_rows"] == 3
        assert res["returned_rows"] == 2
        assert res["truncated"] is True
        assert res["rows"][-1]["session"] == "2024-06-10"
        assert len(res["applied_splits"]) == 1

        # High-volume option_chains directs caller to tessera_query_parquet
        with pytest.raises(ValidationError):
            tools.read("massive:option_chains:2min:option:SPX")

        # Bounded Parquet query with column projection & limit
        pq_res = tools.query_parquet(
            "massive:option_chains:2min:option:SPX",
            start="2024-06-10",
            end="2024-06-10",
            columns=["date", "strike", "bid"],
            limit=2,
        )
        assert pq_res["partitions_matched"] == 1
        assert pq_res["returned_rows"] == 2
        assert pq_res["truncated"] is True
        assert set(pq_res["rows"][0].keys()) == {"date", "strike", "bid"}

        # Overlaps & changes
        ovs = tools.overlaps()
        assert ovs["total_overlaps"] == 1
        assert ovs["overlaps"][0]["symbol"] == "SPX"
        chgs = tools.changes("eodhd:daily_bars:1d:equity:AAPL.US")
        assert chgs["dataset_id"] == "eodhd:daily_bars:1d:equity:AAPL.US"

    def test_mcp_server_registers_read_only_tools_and_executes_calls(self, tmp_path: Path) -> None:
        home = _seed_home(tmp_path)
        server = create_mcp_server(home=home)

        async def _check() -> None:
            tool_list = await server.list_tools()
            names = {t.name for t in tool_list}
            assert {
                "tessera_data_map",
                "tessera_where",
                "tessera_doctor",
                "tessera_find",
                "tessera_describe",
                "tessera_read",
                "tessera_query_parquet",
                "tessera_changes",
                "tessera_overlaps",
            }.issubset(names)
            # Every tool advertises read_only_hint=True and destructive_hint=False
            for t in tool_list:
                assert t.annotations is not None
                assert t.annotations.read_only_hint is True
                assert t.annotations.destructive_hint is False

            res = await server.call_tool("tessera_find", {"query": "AAPL", "limit": 10})
            assert res.is_error is not True
            assert res.content

        asyncio.run(_check())
