"""Nasdaq official split calendar adapter (cross-check against vendor split errors, EC-02)."""

from __future__ import annotations

import datetime as dt
import json
import re

from tessera.adapters.base import (
    Capability,
    FetchSpec,
    HttpRequest,
    ParseResult,
    RateLimit,
    ResponseMeta,
)
from tessera.models import (
    AssetClass,
    DataModel,
    Interval,
    PriceBasis,
    QuarantineRow,
    parse_ratio,
)

__all__ = ["NasdaqSplitsAdapter"]

_URL = "https://api.nasdaq.com/api/calendar/splits"
_RATIO_RE = re.compile(r"^\s*(\d+(?:\.\d+)?)\s*(?::|for|/)\s*(\d+(?:\.\d+)?)\s*$", re.I)


def _us_date(val: object) -> dt.date | None:
    if not isinstance(val, str) or not val or val.upper() == "N/A":
        return None
    for fmt in ("%m/%d/%Y", "%Y-%m-%d"):
        try:
            return dt.datetime.strptime(val.strip(), fmt).date()
        except ValueError:
            continue
    return None


class NasdaqSplitsAdapter:
    """Keyless Nasdaq split calendar adapter for split cross-checking."""

    name = "nasdaq_splits"
    credential_env = None
    capabilities = (
        Capability(
            model=DataModel.CORPORATE_ACTIONS,
            interval=Interval.EVENT,
            asset_classes=(AssetClass.EQUITY, AssetClass.ETF),
            default_basis=PriceBasis.NONE,
            supports_bulk=True,
            cost_units=1,
        ),
    )
    rate_limits = RateLimit(units_per_day=None, requests_per_minute=20, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        params: dict[str, str] = {}
        if spec.symbol and spec.symbol != "*":
            params["symbol"] = spec.symbol.strip().upper()
        if spec.start is not None:
            params["date"] = spec.start.isoformat()
        return [
            HttpRequest(
                method="GET",
                url=_URL,
                endpoint="calendar_splits",
                params=params,
                headers={"Accept": "application/json", "User-Agent": "TesseraMarketData/0.5"},
                cost_units=1,
            )
        ]

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        payload = json.loads(raw_body.decode("utf-8"))
        rows = (payload.get("data") or {}).get("rows")
        if not isinstance(rows, list) or not rows:
            return ParseResult(records=[], empty_confirmed=True)

        sym_filter = request.params.get("symbol", "").upper()
        records: list[dict[str, object]] = []
        bad: list[QuarantineRow] = []

        for idx, item in enumerate(rows):
            sym = str(item.get("symbol", "")).strip().upper()
            if sym_filter and sym != sym_filter:
                continue
            ex_date = _us_date(item.get("executionDate"))
            ratio_str = str(item.get("ratio", ""))
            m = _RATIO_RE.match(ratio_str)
            if ex_date is None or m is None:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        record_date=ex_date,
                        reason=f"invalid_nasdaq_split_ratio: {ratio_str!r}",
                        raw_snippet=str(item)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            try:
                ratio = parse_ratio(m.group(1), m.group(2))
            except Exception as exc:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        record_date=ex_date,
                        reason=f"ratio_error: {exc}",
                        raw_snippet=str(item)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            atype = "split" if ratio.is_forward else "reverse_split"
            records.append(
                {
                    "symbol": sym,
                    "event_key": f"{atype}:{ex_date.isoformat()}:{ratio.num}/{ratio.den}",
                    "action_type": atype,
                    "ex_date": ex_date,
                    "ratio_num": ratio.num,
                    "ratio_den": ratio.den,
                    "declaration_date": _us_date(item.get("announcedDate")),
                    "pay_date": _us_date(item.get("payableDate")),
                }
            )
        return ParseResult(
            records=records, quarantined=bad, empty_confirmed=not records and not bad
        )
