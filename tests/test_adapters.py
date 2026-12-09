"""Tests for all 8 Tessera v0.5 provider adapters (synthetic fixtures, EC-02 & EC-13 quirks)."""

from __future__ import annotations

import datetime as dt
import io
import json
import zipfile

import pytest

from tessera.adapters import (
    CboeAdapter,
    EcbAdapter,
    EodhdAdapter,
    FedAdapter,
    FetchSpec,
    FredAdapter,
    MassiveAdapter,
    NasdaqSplitsAdapter,
    ResponseMeta,
    SecEdgarAdapter,
    TiingoAdapter,
    default_registry,
)
from tessera.errors import ValidationError
from tessera.models import AssetClass, DataModel, Interval


def _meta(ctype: str = "application/json") -> ResponseMeta:
    return ResponseMeta(
        status_code=200,
        content_type=ctype,
        captured_at=dt.datetime(2026, 6, 15, 6, 0, tzinfo=dt.UTC),
        receipt_id="rcpt-test",
    )


class TestDefaultRegistry:
    def test_default_registry_contains_all_eight_provider_families(self) -> None:
        reg = default_registry()
        names = {a.name for a in reg.list_adapters()}
        assert {
            "eodhd",
            "ecb",
            "fred",
            "fed",
            "cboe",
            "massive",
            "sec_edgar",
            "nasdaq_splits",
            "tiingo",
        }.issubset(names)


class TestEodhdAdapter:
    def test_daily_bars_pins_fmt_json_and_marks_volume_split_adjusted(self) -> None:
        adp = EodhdAdapter()
        reqs = adp.build_requests(
            FetchSpec(
                symbol="AAPL.US",
                model=DataModel.DAILY_BARS,
                interval=Interval.D1,
                start=dt.date(2024, 6, 1),
                end=dt.date(2024, 6, 10),
            )
        )
        assert len(reqs) == 1
        assert reqs[0].params["fmt"] == "json"
        assert reqs[0].auth_header_only is True

        body = json.dumps(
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
        ).encode()
        parsed = adp.parse(reqs[0], body, _meta())
        assert len(parsed.records) == 1
        assert parsed.records[0]["volume_split_adjusted"] is True
        assert parsed.records[0]["close"] == 196.5

    def test_dividends_uses_unadjusted_value_and_splits_parses_exact_ratio(self) -> None:
        adp = EodhdAdapter()
        reqs = adp.build_requests(
            FetchSpec(
                symbol="NVDA.US",
                model=DataModel.CORPORATE_ACTIONS,
                interval=Interval.EVENT,
            )
        )
        assert {r.endpoint for r in reqs} == {"splits", "div"}

        split_req = next(r for r in reqs if r.endpoint == "splits")
        split_body = json.dumps([{"date": "2024-06-10", "split": "10.000000/1.000000"}]).encode()
        sp = adp.parse(split_req, split_body, _meta())
        assert sp.records[0]["ratio_num"] == 10
        assert sp.records[0]["ratio_den"] == 1
        assert sp.records[0]["action_type"] == "split"

        div_req = next(r for r in reqs if r.endpoint == "div")
        div_body = json.dumps(
            [
                {
                    "date": "2024-06-11",
                    "value": 0.01,
                    "unadjustedValue": 0.10,
                    "currency": "USD",
                }
            ]
        ).encode()
        dv = adp.parse(div_req, div_body, _meta())
        assert dv.records[0]["cash_amount"] == "0.1"
        assert dv.records[0]["currency"] == "USD"

    def test_index_eod_parses_series_observations(self) -> None:
        adp = EodhdAdapter()
        reqs = adp.build_requests(
            FetchSpec(
                symbol="GSPC.INDX",
                model=DataModel.SERIES_OBSERVATIONS,
                interval=Interval.D1,
                asset_class=AssetClass.CASH_INDEX,
            )
        )
        body = json.dumps([{"date": "2024-06-10", "close": 5360.79}]).encode()
        parsed = adp.parse(reqs[0], body, _meta())
        assert parsed.records[0]["value"] == "5360.79"
        assert parsed.records[0]["unit"] == "index_points"

    def test_rejects_bad_ticker(self) -> None:
        adp = EodhdAdapter()
        with pytest.raises(ValidationError):
            adp.build_requests(
                FetchSpec(symbol="../etc/passwd", model=DataModel.DAILY_BARS, interval=Interval.D1)
            )


class TestEcbAdapter:
    def test_scales_unit_mult_exactly_and_skips_holidays(self) -> None:
        adp = EcbAdapter()
        reqs = adp.build_requests(
            FetchSpec(
                symbol="EXR/D.USD.EUR.SP00.A",
                model=DataModel.SERIES_OBSERVATIONS,
                interval=Interval.D1,
                asset_class=AssetClass.FX,
            )
        )
        assert reqs[0].params["format"] == "csvdata"

        csv_body = (
            b"KEY,FREQ,TIME_PERIOD,OBS_VALUE,OBS_STATUS,UNIT,UNIT_MULT\n"
            b"EXR.D.USD.EUR.SP00.A,D,2024-06-07,1.0885,A,USD,0\n"
            b"EXR.D.USD.EUR.SP00.A,D,2024-06-08,,H,USD,0\n"
            b"EXR.D.USD.EUR.SP00.A,D,2024-06-10,1.25,A,EUR,3\n"
            b"EXR.D.USD.EUR.SP00.A,D,2024-06-11,1E999999,A,EUR,3\n"
        )
        parsed = adp.parse(reqs[0], csv_body, _meta("text/csv"))
        # Holiday H skipped cleanly (not quarantined); overflow row quarantined!
        assert len(parsed.records) == 2
        assert parsed.records[0]["value"] == "1.0885"
        assert parsed.records[1]["value"] == "1250"
        assert len(parsed.quarantined) == 1


class TestFredAndFedAdapters:
    def test_fred_skips_dot_missing_values(self) -> None:
        adp = FredAdapter()
        reqs = adp.build_requests(
            FetchSpec(
                symbol="DGS10",
                model=DataModel.SERIES_OBSERVATIONS,
                interval=Interval.D1,
                asset_class=AssetClass.MACRO,
                start=dt.date(2024, 6, 1),
            )
        )
        assert reqs[0].auth_param_name == "api_key"
        body = json.dumps(
            {
                "observations": [
                    {"date": "2024-06-07", "value": "4.43"},
                    {"date": "2024-06-08", "value": "."},
                    {"date": "2024-06-10", "value": "4.47"},
                ]
            }
        ).encode()
        parsed = adp.parse(reqs[0], body, _meta())
        assert [r["value"] for r in parsed.records] == ["4.43", "4.47"]

    def test_fed_h10_parses_html_table_and_skips_nd(self) -> None:
        adp = FedAdapter()
        reqs = adp.build_requests(
            FetchSpec(
                symbol="DTWEXBGS",
                model=DataModel.SERIES_OBSERVATIONS,
                interval=Interval.D1,
                asset_class=AssetClass.FX,
            )
        )
        html = (
            b'<html><body><table title="Nominal Broad Dollar Index - Daily Index">'
            b"<tr><th>Date</th><th>Rate</th></tr>"
            b"<tr><td>07-JUN-24</td><td>123.4567</td></tr>"
            b"<tr><td>08-JUN-24</td><td>ND</td></tr>"
            b"<tr><td>10-JUN-24</td><td>123.9000</td></tr>"
            b"</table></body></html>"
        )
        parsed = adp.parse(reqs[0], html, _meta("text/html"))
        assert len(parsed.records) == 2
        assert parsed.records[0]["obs_date"] == dt.date(2024, 6, 7)
        assert parsed.records[0]["value"] == "123.4567"
        assert parsed.records[1]["value"] == "123.9"


class TestCboeAdapter:
    def test_parses_vix_close_and_spx_named_column(self) -> None:
        adp = CboeAdapter()
        req_vix = adp.build_requests(
            FetchSpec(
                symbol="VIX",
                model=DataModel.SERIES_OBSERVATIONS,
                interval=Interval.D1,
                asset_class=AssetClass.CASH_INDEX,
            )
        )[0]
        vix_csv = b"DATE,OPEN,HIGH,LOW,CLOSE\n06/07/2024,12.5,13.1,12.1,12.22\n"
        p_vix = adp.parse(req_vix, vix_csv, _meta("text/csv"))
        assert p_vix.records[0]["obs_date"] == dt.date(2024, 6, 7)
        assert p_vix.records[0]["value"] == "12.22"

        req_spx = adp.build_requests(
            FetchSpec(
                symbol="SPX",
                model=DataModel.SERIES_OBSERVATIONS,
                interval=Interval.D1,
                asset_class=AssetClass.CASH_INDEX,
            )
        )[0]
        spx_csv = b"DATE,SPX\n06/07/2024,5346.99\n"
        p_spx = adp.parse(req_spx, spx_csv, _meta("text/csv"))
        assert p_spx.records[0]["value"] == "5346.99"


class TestMassiveAdapter:
    def test_bars_converts_epoch_ms_in_ny_and_rejects_null_split_from(self) -> None:
        adp = MassiveAdapter()
        req = adp.build_requests(
            FetchSpec(
                symbol="AAPL",
                model=DataModel.DAILY_BARS,
                interval=Interval.D1,
                start=dt.date(2024, 6, 1),
                end=dt.date(2024, 6, 10),
            )
        )[0]
        # 2024-06-10 04:00:00 UTC == 2024-06-10 00:00:00 America/New_York (EDT)
        # 2026-12-07 02:00:00 UTC == 2026-12-06 21:00:00 EST (overnight start for Mon 2026-12-07!)
        ts_ms = int(dt.datetime(2024, 6, 10, 4, 0, tzinfo=dt.UTC).timestamp() * 1000)
        ts_overnight_ms = int(dt.datetime(2026, 12, 7, 2, 0, tzinfo=dt.UTC).timestamp() * 1000)
        body = json.dumps(
            {
                "status": "OK",
                "results": [
                    {"t": ts_ms, "o": 195.0, "h": 198.0, "l": 194.5, "c": 197.0, "v": 1000},
                    {
                        "t": ts_overnight_ms,
                        "o": 348.84,
                        "h": 352.16,
                        "l": 345.33,
                        "c": 349.46,
                        "v": 30017582,
                    },
                ],
            }
        ).encode()
        parsed = adp.parse(req, body, _meta())
        assert parsed.records[0]["session"] == dt.date(2024, 6, 10)
        assert parsed.records[1]["session"] == dt.date(2026, 12, 7)
        assert parsed.records[0]["volume_split_adjusted"] is False

        # EC-02 / H-13: Massive split with split_from=None MUST be quarantined, NEVER fabricated!
        sp_req = next(
            r
            for r in adp.build_requests(
                FetchSpec(symbol="AAPL", model=DataModel.CORPORATE_ACTIONS, interval=Interval.EVENT)
            )
            if r.endpoint == "splits"
        )
        sp_body = json.dumps(
            {
                "status": "OK",
                "results": [
                    {"execution_date": "2024-06-10", "split_from": 2, "split_to": 3},
                    {"execution_date": "2024-06-11", "split_from": None, "split_to": 3},
                ],
            }
        ).encode()
        sp = adp.parse(sp_req, sp_body, _meta())
        assert len(sp.records) == 1
        assert sp.records[0]["ratio_num"] == 3
        assert sp.records[0]["ratio_den"] == 2
        assert len(sp.quarantined) == 1


class TestSecEdgarNasdaqAndTiingo:
    def test_sec_edgar_parses_companyfacts_us_gaap(self) -> None:
        adp = SecEdgarAdapter()
        req = adp.build_requests(
            FetchSpec(
                symbol="0000320193",
                model=DataModel.FUNDAMENTALS,
                interval=Interval.QUARTERLY,
                asset_class=AssetClass.FUNDAMENTAL,
            )
        )[0]
        assert "CIK0000320193.json" in req.url
        body = json.dumps(
            {
                "cik": 320193,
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
                },
            }
        ).encode()
        parsed = adp.parse(req, body, _meta())
        assert len(parsed.records) == 1
        assert parsed.records[0]["metric"] == "Revenues"
        assert parsed.records[0]["value"] == "391035000000"

    def test_nasdaq_splits_parses_colon_and_for_ratios(self) -> None:
        adp = NasdaqSplitsAdapter()
        req = adp.build_requests(
            FetchSpec(
                symbol="NVDA",
                model=DataModel.CORPORATE_ACTIONS,
                interval=Interval.EVENT,
            )
        )[0]
        body = json.dumps(
            {
                "data": {
                    "rows": [
                        {
                            "symbol": "NVDA",
                            "ratio": "10 : 1",
                            "executionDate": "06/10/2024",
                            "payableDate": "06/07/2024",
                            "announcedDate": "05/22/2024",
                        },
                        {
                            "symbol": "OTHER",
                            "ratio": "1 for 5",
                            "executionDate": "06/11/2024",
                        },
                    ]
                }
            }
        ).encode()
        parsed = adp.parse(req, body, _meta())
        assert len(parsed.records) == 1
        assert parsed.records[0]["ratio_num"] == 10
        assert parsed.records[0]["ratio_den"] == 1
        assert parsed.records[0]["ex_date"] == dt.date(2024, 6, 10)

    def test_tiingo_parses_zipped_supported_tickers_csv(self) -> None:
        adp = TiingoAdapter()
        req = adp.build_requests(
            FetchSpec(
                symbol="US",
                model=DataModel.LISTINGS,
                interval=Interval.SNAPSHOT,
                asset_class=AssetClass.EQUITY,
            )
        )[0]
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as zf:
            zf.writestr(
                "supported_tickers.csv",
                "ticker,exchange,assetType,priceCurrency,startDate,endDate\n"
                "AAPL,NASDAQ,Stock,USD,1980-12-12,2026-06-14\n"
                "OLDCO,NYSE,Stock,USD,2005-01-03,2021-03-15\n",
            )
        parsed = adp.parse(req, buf.getvalue(), _meta("application/zip"))
        assert len(parsed.records) == 2
        assert parsed.records[1]["symbol"] == "OLDCO"
        assert parsed.records[1]["end_date"] == dt.date(2021, 3, 15)
