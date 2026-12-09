"""Massive.com REST adapter: daily/minute bars, splits (H-13 safe), and dividends."""

from __future__ import annotations

import datetime as dt
import json
import re
from typing import Any

from tessera.adapters.base import (
    Capability,
    FetchSpec,
    HttpRequest,
    ParseResult,
    RateLimit,
    ResponseMeta,
)
from tessera.errors import ValidationError
from tessera.models import (
    AssetClass,
    DataModel,
    Interval,
    PriceBasis,
    QuarantineRow,
    normalize_decimal,
    parse_ratio,
)

__all__ = ["MassiveAdapter"]

_BASE = "https://api.massive.com"
_TICKER = re.compile(r"[A-Z][A-Z0-9.:-]{0,20}")


class MassiveAdapter:
    """Massive.com adapter (Bearer auth, free-tier friendly 5 req/min default)."""

    name = "massive"
    credential_env = "MASSIVE_API_KEY"
    capabilities = (
        Capability(
            model=DataModel.DAILY_BARS,
            interval=Interval.D1,
            asset_classes=(AssetClass.EQUITY, AssetClass.ETF, AssetClass.CASH_INDEX),
            default_basis=PriceBasis.RAW,
            cost_units=1,
        ),
        Capability(
            model=DataModel.INTRADAY_BARS,
            interval=Interval.M1,
            asset_classes=(AssetClass.EQUITY, AssetClass.ETF, AssetClass.CASH_INDEX),
            default_basis=PriceBasis.RAW,
            cost_units=1,
        ),
        Capability(
            model=DataModel.CORPORATE_ACTIONS,
            interval=Interval.EVENT,
            asset_classes=(AssetClass.EQUITY, AssetClass.ETF),
            default_basis=PriceBasis.NONE,
            cost_units=1,
        ),
    )
    rate_limits = RateLimit(units_per_day=None, requests_per_minute=5, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        ticker = spec.symbol.strip().upper()
        if not _TICKER.fullmatch(ticker) or ".." in ticker:
            raise ValidationError(f"Invalid Massive.com ticker {spec.symbol!r}")

        if spec.model in (DataModel.DAILY_BARS, DataModel.INTRADAY_BARS):
            span = "day" if spec.model == DataModel.DAILY_BARS else "minute"
            start = (spec.start or dt.date(2020, 1, 1)).isoformat()
            end = (spec.end or dt.datetime.now(dt.UTC).date()).isoformat()
            return [
                HttpRequest(
                    method="GET",
                    url=f"{_BASE}/v2/aggs/ticker/{ticker}/range/1/{span}/{start}/{end}",
                    endpoint="bars" if span == "day" else "minute_bars",
                    params={"adjusted": "false", "sort": "asc", "limit": "50000"},
                    cost_units=1,
                    auth_header_only=True,
                )
            ]

        if spec.model == DataModel.CORPORATE_ACTIONS:
            s_params: dict[str, str] = {"ticker": ticker, "limit": "5000"}
            d_params: dict[str, str] = {"ticker": ticker, "limit": "5000"}
            if spec.start is not None:
                s_params["execution_date.gte"] = spec.start.isoformat()
                d_params["ex_dividend_date.gte"] = spec.start.isoformat()
            if spec.end is not None:
                s_params["execution_date.lte"] = spec.end.isoformat()
                d_params["ex_dividend_date.lte"] = spec.end.isoformat()
            return [
                HttpRequest(
                    method="GET",
                    url=f"{_BASE}/stocks/v1/splits",
                    endpoint="splits",
                    params=s_params,
                    cost_units=1,
                    auth_header_only=True,
                ),
                HttpRequest(
                    method="GET",
                    url=f"{_BASE}/stocks/v1/dividends",
                    endpoint="dividends",
                    params=d_params,
                    cost_units=1,
                    auth_header_only=True,
                ),
            ]

        raise ValidationError(f"MassiveAdapter does not support model {spec.model}")

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        payload = json.loads(raw_body.decode("utf-8"))
        if payload.get("status") == "ERROR":
            return ParseResult(
                records=[],
                quarantined=[
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=0,
                        reason=f"massive_error: {payload.get('error', 'unknown')}",
                        raw_snippet=str(payload)[:200],
                        recorded_at=meta.captured_at,
                    )
                ],
            )
        results = payload.get("results")
        if not results:
            return ParseResult(records=[], empty_confirmed=True)
        if not isinstance(results, list):
            return ParseResult(
                records=[],
                quarantined=[
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=0,
                        reason="massive_results_not_list",
                        raw_snippet=str(results)[:200],
                        recorded_at=meta.captured_at,
                    )
                ],
            )

        if request.endpoint == "bars":
            return self._parse_daily_bars(results)
        if request.endpoint == "minute_bars":
            return self._parse_minute_bars(results)
        if request.endpoint == "splits":
            return self._parse_splits(results, meta)
        if request.endpoint == "dividends":
            return self._parse_dividends(results, meta)
        raise ValidationError(f"Unsupported Massive endpoint: {request.endpoint}")

    def _parse_daily_bars(self, rows: list[dict[str, Any]]) -> ParseResult:
        records = []
        for r in rows:
            ts_ms = r.get("t")
            # Massive daily aggregates emit UTC timestamps between 00:00Z and 05:00Z
            # (midnight EDT/EST or overnight-session start like 02:00Z = 21:00 EST prev day);
            # UTC date always matches the true trading session date.
            sess = (
                dt.datetime.fromtimestamp(int(ts_ms) / 1000.0, tz=dt.UTC).date()
                if ts_ms is not None
                else None
            )
            records.append(
                {
                    "session": sess,
                    "open": r.get("o"),
                    "high": r.get("h"),
                    "low": r.get("l"),
                    "close": r.get("c"),
                    "volume": r.get("v", 0.0),
                    "adjusted_close": None,
                    "volume_split_adjusted": False,
                }
            )
        return ParseResult(records=records)

    def _parse_minute_bars(self, rows: list[dict[str, Any]]) -> ParseResult:
        records = [
            {
                "timestamp": dt.datetime.fromtimestamp(int(r["t"]) / 1000.0, tz=dt.UTC),
                "open": float(r["o"]),
                "high": float(r["h"]),
                "low": float(r["l"]),
                "close": float(r["c"]),
                "volume": float(r.get("v", 0.0)),
                "vwap": float(r["vw"]) if r.get("vw") is not None else None,
                "trades": int(r["n"]) if r.get("n") is not None else None,
            }
            for r in rows
            if r.get("t") is not None
        ]
        return ParseResult(records=records)

    def _parse_splits(self, rows: list[dict[str, Any]], meta: ResponseMeta) -> ParseResult:
        records: list[dict[str, Any]] = []
        bad: list[QuarantineRow] = []
        for idx, r in enumerate(rows):
            ex_s = r.get("execution_date")
            s_to = r.get("split_to")
            s_from = r.get("split_from")
            # EC-02 / H-13: strictly reject missing split_from or split_to
            if not ex_s or s_to is None or s_from is None:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        reason="missing_split_date_or_terms",
                        raw_snippet=str(r)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            try:
                day = dt.date.fromisoformat(str(ex_s)[:10])
                ratio = parse_ratio(str(s_to), str(s_from))
            except Exception as exc:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        reason=f"invalid_massive_split: {exc}",
                        raw_snippet=str(r)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            atype = "split" if ratio.is_forward else "reverse_split"
            records.append(
                {
                    "event_key": f"{atype}:{day.isoformat()}:{ratio.num}/{ratio.den}",
                    "action_type": atype,
                    "ex_date": day,
                    "ratio_num": ratio.num,
                    "ratio_den": ratio.den,
                }
            )
        return ParseResult(records=records, quarantined=bad)

    def _parse_dividends(self, rows: list[dict[str, Any]], meta: ResponseMeta) -> ParseResult:
        records: list[dict[str, Any]] = []
        bad: list[QuarantineRow] = []
        for idx, r in enumerate(rows):
            ex_s = r.get("ex_dividend_date")
            amt = r.get("cash_amount")
            if not ex_s or amt is None:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        reason="missing_dividend_date_or_amount",
                        raw_snippet=str(r)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            try:
                day = dt.date.fromisoformat(str(ex_s)[:10])
                cash = normalize_decimal(str(amt))
            except Exception as exc:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        reason=f"invalid_massive_dividend: {exc}",
                        raw_snippet=str(r)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            records.append(
                {
                    "event_key": f"cash_dividend:{day.isoformat()}:{cash}",
                    "action_type": "cash_dividend",
                    "ex_date": day,
                    "cash_amount": cash,
                    "currency": r.get("currency"),
                    "declaration_date": (
                        dt.date.fromisoformat(str(r["declaration_date"])[:10])
                        if r.get("declaration_date")
                        else None
                    ),
                    "pay_date": (
                        dt.date.fromisoformat(str(r["pay_date"])[:10])
                        if r.get("pay_date")
                        else None
                    ),
                }
            )
        return ParseResult(records=records, quarantined=bad)
