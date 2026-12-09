"""Phase 2 tests: adapter contract, ingest pipeline, receipts, validation, catalog, API & CLI."""

from __future__ import annotations

import datetime as dt
import gzip
import json
import sqlite3
from pathlib import Path

import httpx
import pyarrow as pa
import pytest

from tessera.adapters.base import (
    AdapterRegistry,
    Capability,
    FetchSpec,
    HttpRequest,
    ParseResult,
    RateLimit,
    ResponseMeta,
)
from tessera.api import Tessera
from tessera.cli import main as cli_main
from tessera.config import init_home
from tessera.models import (
    AssetClass,
    ChangeType,
    DataModel,
    Interval,
    ParseStatus,
    PriceBasis,
    StorageTier,
    make_dataset_id,
)
from tessera.models.schemas import OPTION_CHAINS_SCHEMA
from tessera.storage.parquet import write_parquet_atomic


class _StubDailyAdapter:
    """Minimal pure test adapter conforming to UML 01 Adapter protocol."""

    name = "stub"
    credential_env = "STUB_API_KEY"
    capabilities = (
        Capability(
            model=DataModel.DAILY_BARS,
            interval=Interval.D1,
            asset_classes=(AssetClass.EQUITY,),
            default_basis=PriceBasis.RAW,
            cost_units=1,
        ),
    )
    rate_limits = RateLimit(units_per_day=100, requests_per_minute=60, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        params: dict[str, str] = {}
        if spec.start:
            params["from"] = spec.start.isoformat()
        if spec.end:
            params["to"] = spec.end.isoformat()
        return [
            HttpRequest(
                method="GET",
                url=f"https://api.stub.test/eod/{spec.symbol}",
                params=params,
                endpoint="eod",
                cost_units=1,
                auth_header_only=True,
            )
        ]

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        payload = json.loads(raw_body.decode("utf-8"))
        if not payload:
            return ParseResult(records=[], empty_confirmed=True)
        return ParseResult(records=payload)


class TestIngestPipelineEndToEnd:
    """Seq 1, EC-01, EC-04, EC-08, EC-09, EC-13."""

    def test_subscribe_fetch_quarantine_correction_tier_and_snapshot(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("STUB_API_KEY", "secret-key-99999")
        call_log: list[httpx.Request] = []
        responses_queue: list[tuple[int, bytes, dict[str, str]]] = [
            # Run 1: 2 valid bars + 1 invalid all-zero OHLC bar (should be quarantined!)
            (
                200,
                json.dumps(
                    [
                        {
                            "session": "2024-06-07",
                            "open": 100.0,
                            "high": 105.0,
                            "low": 99.0,
                            "close": 104.0,
                            "volume": 1000.0,
                            "adjusted_close": 104.0,
                        },
                        {
                            "session": "2024-06-10",
                            "open": 104.0,
                            "high": 108.0,
                            "low": 103.0,
                            "close": 107.0,
                            "volume": 1200.0,
                            "adjusted_close": 107.0,
                        },
                        {
                            "session": "2024-06-11",
                            "open": 0.0,
                            "high": 0.0,
                            "low": 0.0,
                            "close": 0.0,
                            "volume": 0.0,
                        },
                    ]
                ).encode("utf-8"),
                {"content-type": "application/json"},
            ),
            # Run 2 (next day): provider corrects 2024-06-10 close from 107.0 -> 107.50
            (
                200,
                json.dumps(
                    [
                        {
                            "session": "2024-06-10",
                            "open": 104.0,
                            "high": 108.0,
                            "low": 103.0,
                            "close": 107.5,
                            "volume": 1200.0,
                            "adjusted_close": 107.5,
                        },
                    ]
                ).encode("utf-8"),
                {"content-type": "application/json"},
            ),
        ]

        def handler(req: httpx.Request) -> httpx.Response:
            call_log.append(req)
            status, body, headers = responses_queue.pop(0)
            return httpx.Response(status, content=body, headers=headers)

        home = tmp_path / "home"
        init_home(home, archive_root=tmp_path / "archive")
        reg = AdapterRegistry()
        reg.register(_StubDailyAdapter())
        app = Tessera.open(home, adapters=reg, http_transport=httpx.MockTransport(handler))

        app.subs_add(
            source="stub",
            symbol="AAPL.US",
            model=DataModel.DAILY_BARS,
            interval=Interval.D1,
            asset_class=AssetClass.EQUITY,
            calendar="XNYS",
            history_start=dt.date(2024, 6, 1),
        )

        # Day 1 run
        day1 = dt.datetime(2024, 6, 12, 8, 0, tzinfo=dt.UTC)
        summary1 = app.run(now_utc=day1)
        assert summary1.fetched == 1
        assert summary1.rows_written == 2
        assert summary1.quarantined == 1
        # Credential injected ONLY via Authorization header, never in URL (EC-09)
        assert "secret-key-99999" not in str(call_log[0].url)
        assert call_log[0].headers.get("Authorization") == "Bearer secret-key-99999"

        # Same-day rerun skips already-fetched request (EC-01: zero wasted quota)
        summary1_repeat = app.run(now_utc=day1 + dt.timedelta(hours=2))
        assert summary1_repeat.fetched == 0
        assert len(call_log) == 1

        # Day 2 run picks up provider correction via 14-day lookback and logs audit
        day2 = dt.datetime(2024, 6, 13, 8, 0, tzinfo=dt.UTC)
        summary2 = app.run(now_utc=day2)
        assert summary2.fetched == 1
        assert summary2.corrections == 2  # close + adjusted_close

        ds_id = make_dataset_id(
            "stub", DataModel.DAILY_BARS, Interval.D1, AssetClass.EQUITY, "AAPL.US"
        )
        changes = app.changes(ds_id)
        assert any(
            c.change_type == ChangeType.CORRECTION
            and c.field_name == "close"
            and c.old_value == "107.0"
            and c.new_value == "107.5"
            for c in changes
        )

        # DATA_MAP.md generated and lists AAPL.US
        assert app.config.data_map_path.is_file()
        assert "AAPL.US" in app.config.data_map_path.read_text(encoding="utf-8")

        # Retiring subscription stops daily fetches but preserves stored history (State 2)
        app.subs_remove("stub", "AAPL.US", DataModel.DAILY_BARS)
        summary3 = app.run(now_utc=day2 + dt.timedelta(days=1))
        assert summary3.fetched == 0
        assert app.read(ds_id).table.num_rows == 2
        app.close()

    def test_empty_response_settled_and_multimember_gzip_decoded(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        monkeypatch.setenv("STUB_API_KEY", "k-test-1234")
        # Multi-member gzip payload (EC-13): two concatenated gzip streams forming "[]"
        multi_gz = gzip.compress(b"[") + gzip.compress(b"]")

        def handler(_req: httpx.Request) -> httpx.Response:
            return httpx.Response(
                200, content=multi_gz, headers={"content-type": "application/json"}
            )

        home = tmp_path / "home"
        init_home(home)
        reg = AdapterRegistry()
        reg.register(_StubDailyAdapter())
        app = Tessera.open(home, adapters=reg, http_transport=httpx.MockTransport(handler))
        app.subs_add(
            source="stub",
            symbol="DELIST.US",
            model=DataModel.DAILY_BARS,
            interval=Interval.D1,
            asset_class=AssetClass.EQUITY,
        )
        t0 = dt.datetime(2024, 6, 12, 8, 0, tzinfo=dt.UTC)
        s = app.run(now_utc=t0)
        assert s.empty == 1
        with app.db.read() as conn:
            row = conn.execute("SELECT parse_status FROM receipts").fetchone()
        assert row["parse_status"] == ParseStatus.EMPTY.value
        app.close()


class TestLegacyScannerOverlapsAndCLI:
    """Seq 4 Stage 1, EC-10, EC-11, and CLI surface."""

    def _write_option_parquet(self, path: Path, underlying: str, day: dt.date) -> None:
        tbl = pa.table(
            {
                "timestamp": [dt.datetime.combine(day, dt.time(15, 0), tzinfo=dt.UTC)],
                "underlying": [underlying],
                "expiration": [day + dt.timedelta(days=7)],
                "strike": [5300.0],
                "right": ["C"],
                "bid": [10.0],
                "ask": [10.5],
                "last": [10.2],
                "volume": [10.0],
                "open_interest": [100.0],
                "iv": [0.15],
                "delta": [0.5],
                "underlying_price": [5300.0],
            },
            schema=OPTION_CHAINS_SCHEMA,
        )
        write_parquet_atomic(tbl, path)

    def test_register_legacy_parquet_and_sqlite_and_detect_overlaps(self, tmp_path: Path) -> None:
        home = tmp_path / "home"
        init_home(home)
        app = Tessera.open(home)

        # Two overlapping legacy Parquet trees (like spx_0dte_intraday & spx_wide_eod)
        dir_a = tmp_path / "legacy_spx_a"
        dir_b = tmp_path / "legacy_spx_b"
        self._write_option_parquet(dir_a / "spx_2024.parquet", "SPX", dt.date(2024, 6, 10))
        self._write_option_parquet(dir_b / "spx_2024.parquet", "SPX", dt.date(2024, 6, 10))

        # Plus a parallel legacy SQLite DB
        legacy_db = tmp_path / "legacy_prices.db"
        con = sqlite3.connect(legacy_db)
        con.execute("CREATE TABLE quotes (symbol TEXT, date TEXT, close REAL)")
        con.execute("INSERT INTO quotes VALUES ('SPX', '2024-06-10', 5360.0)")
        con.commit()
        con.close()

        r1 = app.register_legacy(
            dir_a,
            kind="parquet_dir",
            source="legacy_a",
            model=DataModel.OPTION_CHAINS,
            interval=Interval.M2,
            asset_class=AssetClass.OPTION,
            symbol_col="underlying",
            date_col="timestamp",
        )
        r2 = app.register_legacy(
            dir_b,
            kind="parquet_dir",
            source="legacy_b",
            model=DataModel.OPTION_CHAINS,
            interval=Interval.M2,
            asset_class=AssetClass.OPTION,
            symbol_col="underlying",
            date_col="timestamp",
        )
        r3 = app.register_legacy(legacy_db, kind="sqlite_db", source="legacy_sqlite")
        assert r1.datasets_found == 1
        assert r2.datasets_found == 1
        assert r3.datasets_found == 1

        # Fresh search finds both SPX option trees cleanly
        hits = app.find("SPX", model=DataModel.OPTION_CHAINS)
        assert len(hits) == 2
        assert all(h.storage_tier == StorageTier.EXTERNAL_READONLY for h in hits)

        # Overlap detector flags SPX option_chains 2min present in 2 sources
        overlaps = app.overlaps()
        assert len(overlaps) == 1
        assert overlaps[0].symbol == "SPX"
        assert len(overlaps[0].dataset_ids) == 2
        app.close()

    def test_cli_init_where_find_and_non_finite_rejection(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        home = tmp_path / "cli_home"
        assert cli_main(["--home", str(home), "init"]) == 0
        capsys.readouterr()
        assert cli_main(["--home", str(home), "where", "--json"]) == 0
        out = json.loads(capsys.readouterr().out)
        assert Path(out["data_home"]) == home.resolve()

        assert cli_main(["--home", str(home), "find", "--json"]) == 0
        found = json.loads(capsys.readouterr().out)
        assert found == []

        # EC-13: non-finite CLI floats rejected cleanly
        rc = cli_main(["--home", str(home), "archive", "--after-days", "90", "--limit", "0"])
        assert rc == 2

        # doctor, data-map, and --version
        assert cli_main(["--home", str(home), "doctor", "--json"]) == 0
        doc = json.loads(capsys.readouterr().out)
        assert doc["ok"] is True
        assert doc["sqlite_integrity"] == "ok"

        assert cli_main(["--home", str(home), "data-map", "--json"]) == 0
        dm = json.loads(capsys.readouterr().out)
        assert Path(dm["data_map_path"]).is_file()

        assert cli_main(["--version"]) == 0

    def test_fundamentals_listings_persistence_build_error_isolation_and_dotenv(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        import io
        import zipfile

        home = tmp_path / "live_models"
        init_home(home)
        (home / ".env").write_text(
            "SEC_EDGAR_USER_AGENT='TesseraTest/0.5 (test@example.com)'\n"
            "EODHD_API_KEY=dotenv_secret_val\n",
            encoding="utf-8",
        )
        monkeypatch.delenv("SEC_EDGAR_USER_AGENT", raising=False)
        monkeypatch.setenv("EODHD_API_KEY", "shell_wins_val")

        # Prepare synthetic SEC EDGAR companyfacts & Tiingo zip responses
        edgar_payload = json.dumps(
            {
                "facts": {
                    "us-gaap": {
                        "Revenues": {
                            "units": {
                                "USD": [
                                    {
                                        "end": "2024-09-28",
                                        "filed": "2024-11-01",
                                        "form": "10-K",
                                        "val": 391035000000,
                                    }
                                ]
                            }
                        }
                    }
                }
            }
        ).encode("utf-8")

        zbuf = io.BytesIO()
        with zipfile.ZipFile(zbuf, "w") as zf:
            zf.writestr(
                "supported_tickers.csv",
                "ticker,exchange,assetType,priceCurrency,startDate,endDate\n"
                "AAPL,NASDAQ,Stock,USD,1980-12-12,2026-12-07\n"
                "OLDX,NYSE,Stock,USD,2005-01-03,2021-06-30\n",
            )
        tiingo_zip = zbuf.getvalue()

        def handler(request: httpx.Request) -> httpx.Response:
            if "data.sec.gov" in str(request.url):
                return httpx.Response(
                    200, content=edgar_payload, headers={"content-type": "application/json"}
                )
            if "tiingo.com" in str(request.url):
                return httpx.Response(
                    200, content=tiingo_zip, headers={"content-type": "application/zip"}
                )
            return httpx.Response(404, text="not found")

        app = Tessera.open(home, http_transport=httpx.MockTransport(handler))
        # .env loaded SEC_EDGAR_USER_AGENT, while explicit shell env won for EODHD_API_KEY
        assert app.doctor()["credentials_configured"]["EODHD_API_KEY"] is True
        assert app.redactor.redact("key=shell_wins_val") == "key=[REDACTED]"

        # Add one invalid fed sub + valid sec_edgar + valid tiingo subs
        app.subs_add(
            source="fed",
            symbol="BAD_SYM",
            model=DataModel.SERIES_OBSERVATIONS,
            interval=Interval.D1,
            asset_class=AssetClass.FX,
        )
        app.subs_add(
            source="sec_edgar",
            symbol="0000320193:Revenues",
            model=DataModel.FUNDAMENTALS,
            interval=Interval.QUARTERLY,
            asset_class=AssetClass.FUNDAMENTAL,
        )
        app.subs_add(
            source="tiingo",
            symbol="US",
            model=DataModel.LISTINGS,
            interval=Interval.SNAPSHOT,
            asset_class=AssetClass.EQUITY,
        )

        fixed_now = dt.datetime(2026, 12, 8, 12, 0, tzinfo=dt.UTC)
        summary = app.run(now_utc=fixed_now)
        # Bad fed subscription recorded in errors without aborting sec_edgar & tiingo!
        assert len(summary.errors) == 1
        assert "fed:BAD_SYM" in summary.errors[0]
        assert summary.fetched == 2
        assert summary.rows_written == 3  # 1 SEC fact + 2 Tiingo listings

        # Both models are readable via app.read()
        f_res = app.read("sec_edgar:fundamentals:quarterly:fundamental:0000320193:Revenues")
        assert f_res.table.num_rows == 1
        assert f_res.table.to_pylist()[0]["value"] == "391035000000"

        l_res = app.read("tiingo:listings:snapshot:equity:US")
        assert l_res.table.num_rows == 2
        assert {r["symbol"] for r in l_res.table.to_pylist()} == {"AAPL", "OLDX"}

        # Same-day re-run deduplicates both receipts cleanly
        summary2 = app.run(source_filter="tiingo", now_utc=fixed_now)
        assert summary2.fetched == 0
        assert summary2.skipped_already_fetched == 1
        app.close()
