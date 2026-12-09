"""Cboe historical index CSV adapter (VIX family, VVIX, SKEW, SPX_History cross-check)."""

from __future__ import annotations

import csv
import datetime as dt
import io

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
)

__all__ = ["CboeAdapter"]

_BASE = "https://cdn-api.cboe.com/api/global/us_indices/daily_prices"
_OHLC_SERIES = frozenset({"VIX", "VIX3M", "VIX9D", "VIX6M"})
_LEVEL_SERIES = frozenset({"VVIX", "SKEW", "SPX"})
_ALL_SERIES = _OHLC_SERIES | _LEVEL_SERIES


class CboeAdapter:
    """Keyless Cboe daily index CSV adapter."""

    name = "cboe"
    credential_env = None
    capabilities = (
        Capability(
            model=DataModel.SERIES_OBSERVATIONS,
            interval=Interval.D1,
            asset_classes=(AssetClass.CASH_INDEX,),
            default_basis=PriceBasis.NONE,
            cost_units=1,
        ),
    )
    rate_limits = RateLimit(units_per_day=None, requests_per_minute=15, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        sym = spec.symbol.strip().upper()
        if sym not in _ALL_SERIES:
            raise ValidationError(
                f"Unsupported Cboe index {spec.symbol!r} (supported: {sorted(_ALL_SERIES)})"
            )
        return [
            HttpRequest(
                method="GET",
                url=f"{_BASE}/{sym}_History.csv",
                endpoint="history_csv",
                params={"symbol": sym},
                cost_units=1,
            )
        ]

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        sym = request.params.get("symbol", "").upper()
        val_col = "CLOSE" if sym in _OHLC_SERIES else sym
        text = raw_body.decode("utf-8-sig", "replace").strip()
        if not text:
            return ParseResult(records=[], empty_confirmed=True)

        reader = csv.DictReader(io.StringIO(text))
        records: list[dict[str, object]] = []
        bad: list[QuarantineRow] = []
        for idx, row in enumerate(reader):
            norm_row = {k.strip().upper(): (v or "").strip() for k, v in row.items() if k}
            raw_date = norm_row.get("DATE", "")
            raw_val = norm_row.get(val_col, "")
            if not raw_val:
                continue
            try:
                day = dt.datetime.strptime(raw_date, "%m/%d/%Y").date()
                val = normalize_decimal(raw_val)
            except Exception as exc:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        reason=f"invalid_cboe_row: {exc}",
                        raw_snippet=str(norm_row)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            records.append({"obs_date": day, "value": val, "unit": "index_points"})
        return ParseResult(
            records=records, quarantined=bad, empty_confirmed=not records and not bad
        )
