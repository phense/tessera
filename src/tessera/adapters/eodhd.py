"""EODHD adapter: daily bars (.US/.XETRA/.FOREX), .INDX closes, splits, dividends (EC-02/13)."""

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

__all__ = ["EodhdAdapter"]

_BASE = "https://eodhd.com/api"
_TICKER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,31}(?:\.[A-Za-z0-9_-]{1,16})?")
_BAR_EXCHANGES = frozenset({"US", "XETRA", "FOREX"})


def _check_ticker(symbol: str) -> str:
    if not _TICKER.fullmatch(symbol):
        raise ValidationError(f"Invalid EODHD ticker {symbol!r} (expected e.g. AAPL.US)")
    return symbol


def _opt_date(val: Any) -> dt.date | None:
    if not isinstance(val, str) or not val or val.startswith("0000"):
        return None
    try:
        return dt.date.fromisoformat(val[:10])
    except ValueError:
        return None


class EodhdAdapter:
    """EODHD REST adapter with Bearer auth, fmt=json pinning, and exact corporate-action parsing."""

    name = "eodhd"
    credential_env = "EODHD_API_KEY"
    capabilities = (
        Capability(
            model=DataModel.DAILY_BARS,
            interval=Interval.D1,
            asset_classes=(AssetClass.EQUITY, AssetClass.ETF, AssetClass.FX),
            default_basis=PriceBasis.RAW,
            supports_bulk=True,
            cost_units=1,
        ),
        Capability(
            model=DataModel.SERIES_OBSERVATIONS,
            interval=Interval.D1,
            asset_classes=(AssetClass.CASH_INDEX,),
            default_basis=PriceBasis.NONE,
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
    rate_limits = RateLimit(units_per_day=100_000, requests_per_minute=1000, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        symbol = _check_ticker(spec.symbol)
        base_params: dict[str, str] = {"fmt": "json"}
        if spec.start is not None:
            base_params["from"] = spec.start.isoformat()
        if spec.end is not None:
            base_params["to"] = spec.end.isoformat()

        if spec.model == DataModel.DAILY_BARS:
            _, sep, exch = symbol.rpartition(".")
            if not sep or exch.upper() not in _BAR_EXCHANGES:
                raise ValidationError(
                    f"EODHD daily_bars requires .US, .XETRA, or .FOREX suffix; got {symbol!r}"
                )
            params = {**base_params, "period": "d", "order": "a"}
            return [
                HttpRequest(
                    method="GET",
                    url=f"{_BASE}/eod/{symbol}",
                    endpoint="eod",
                    params=params,
                    cost_units=1,
                    auth_header_only=True,
                )
            ]

        if spec.model == DataModel.SERIES_OBSERVATIONS:
            if not symbol.upper().endswith(".INDX"):
                raise ValidationError(f"EODHD index closes require .INDX suffix; got {symbol!r}")
            params = {**base_params, "period": "d", "order": "a"}
            return [
                HttpRequest(
                    method="GET",
                    url=f"{_BASE}/eod/{symbol}",
                    endpoint="index_eod",
                    params=params,
                    cost_units=1,
                    auth_header_only=True,
                )
            ]

        if spec.model == DataModel.CORPORATE_ACTIONS:
            return [
                HttpRequest(
                    method="GET",
                    url=f"{_BASE}/splits/{symbol}",
                    endpoint="splits",
                    params=dict(base_params),
                    cost_units=1,
                    auth_header_only=True,
                ),
                HttpRequest(
                    method="GET",
                    url=f"{_BASE}/div/{symbol}",
                    endpoint="div",
                    params=dict(base_params),
                    cost_units=1,
                    auth_header_only=True,
                ),
            ]

        raise ValidationError(f"EODHD does not support model {spec.model}")

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        try:
            payload = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as exc:
            return ParseResult(
                records=[],
                quarantined=[
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=0,
                        reason=f"malformed_json: {exc}",
                        raw_snippet=raw_body[:200].decode("utf-8", "replace"),
                        recorded_at=meta.captured_at,
                    )
                ],
            )
        if not isinstance(payload, list):
            return ParseResult(
                records=[],
                quarantined=[
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=0,
                        reason="expected_json_list",
                        raw_snippet=str(payload)[:200],
                        recorded_at=meta.captured_at,
                    )
                ],
            )
        if not payload:
            return ParseResult(records=[], empty_confirmed=True)

        if request.endpoint == "eod":
            return self._parse_bars(payload)
        if request.endpoint == "index_eod":
            return self._parse_index(payload, meta)
        if request.endpoint == "splits":
            return self._parse_splits(payload, meta)
        if request.endpoint == "div":
            return self._parse_dividends(payload, meta)
        raise ValidationError(f"Unsupported EODHD endpoint: {request.endpoint}")

    def _parse_bars(self, rows: list[dict[str, Any]]) -> ParseResult:
        # EODHD delivers raw OHLC and already split-adjusted volume (@capture, EC-02)
        records = [
            {
                "session": r.get("date"),
                "open": r.get("open"),
                "high": r.get("high"),
                "low": r.get("low"),
                "close": r.get("close"),
                "volume": r.get("volume", 0.0),
                "adjusted_close": r.get("adjusted_close"),
                "volume_split_adjusted": True,
            }
            for r in rows
            if isinstance(r, dict)
        ]
        return ParseResult(records=records)

    def _parse_index(self, rows: list[dict[str, Any]], meta: ResponseMeta) -> ParseResult:
        records: list[dict[str, Any]] = []
        bad: list[QuarantineRow] = []
        for idx, r in enumerate(rows):
            day = _opt_date(r.get("date")) if isinstance(r, dict) else None
            val = r.get("close") if isinstance(r, dict) else None
            if day is None or val is None:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        record_date=day,
                        reason="missing_index_date_or_close",
                        raw_snippet=str(r)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            records.append(
                {
                    "obs_date": day,
                    "value": normalize_decimal(str(val)),
                    "unit": "index_points",
                }
            )
        return ParseResult(records=records, quarantined=bad)

    def _parse_splits(self, rows: list[dict[str, Any]], meta: ResponseMeta) -> ParseResult:
        records: list[dict[str, Any]] = []
        bad: list[QuarantineRow] = []
        for idx, r in enumerate(rows):
            day = _opt_date(r.get("date")) if isinstance(r, dict) else None
            raw_split = r.get("split") if isinstance(r, dict) else None
            if day is None or not isinstance(raw_split, str) or "/" not in raw_split:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        record_date=day,
                        reason="invalid_split_row",
                        raw_snippet=str(r)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            new_s, _, old_s = raw_split.partition("/")
            try:
                ratio = parse_ratio(new_s.strip(), old_s.strip())
            except ValidationError as exc:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        record_date=day,
                        reason=f"invalid_split_ratio: {exc}",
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
        return ParseResult(
            records=records,
            quarantined=bad,
            source_notes="EODHD does not distinguish stock dividends from splits",
        )

    def _parse_dividends(self, rows: list[dict[str, Any]], meta: ResponseMeta) -> ParseResult:
        records: list[dict[str, Any]] = []
        bad: list[QuarantineRow] = []
        for idx, r in enumerate(rows):
            day = _opt_date(r.get("date")) if isinstance(r, dict) else None
            # EC-13: unadjustedValue is cash paid; fall back to value only if absent
            raw_amt = (
                r.get("unadjustedValue")
                if isinstance(r, dict) and r.get("unadjustedValue") is not None
                else (r.get("value") if isinstance(r, dict) else None)
            )
            if day is None or raw_amt is None:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        record_date=day,
                        reason="missing_dividend_date_or_amount",
                        raw_snippet=str(r)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            try:
                cash = normalize_decimal(str(raw_amt))
            except ValidationError:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        record_date=day,
                        reason="invalid_dividend_amount",
                        raw_snippet=str(r)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            currency = r.get("currency") if isinstance(r.get("currency"), str) else None
            records.append(
                {
                    "event_key": f"cash_dividend:{day.isoformat()}:{cash}",
                    "action_type": "cash_dividend",
                    "ex_date": day,
                    "cash_amount": cash,
                    "currency": currency,
                    "declaration_date": _opt_date(r.get("declarationDate")),
                    "pay_date": _opt_date(r.get("paymentDate")),
                }
            )
        return ParseResult(records=records, quarantined=bad)
