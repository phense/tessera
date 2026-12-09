"""SEC EDGAR XBRL companyfacts adapter (keyless, User-Agent compliant)."""

from __future__ import annotations

import datetime as dt
import json
import os
import re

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
    normalize_decimal,
)

__all__ = ["SecEdgarAdapter"]

_BASE = "https://data.sec.gov/api/xbrl/companyfacts"
_DIGITS = re.compile(r"\d{1,10}")


class SecEdgarAdapter:
    """SEC EDGAR US-GAAP company facts adapter (symbol = 1-10 digit CIK, optional :Metric)."""

    name = "sec_edgar"
    credential_env = None
    capabilities = (
        Capability(
            model=DataModel.FUNDAMENTALS,
            interval=Interval.QUARTERLY,
            asset_classes=(AssetClass.FUNDAMENTAL, AssetClass.EQUITY),
            default_basis=PriceBasis.NONE,
            cost_units=1,
        ),
    )
    rate_limits = RateLimit(units_per_day=None, requests_per_minute=300, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        cik_raw, _, metric_filter = spec.symbol.strip().partition(":")
        cik_digits = cik_raw.upper().removeprefix("CIK")
        if not _DIGITS.fullmatch(cik_digits):
            raise ValidationError(
                f"SEC EDGAR target must be a numeric CIK (e.g. 0000320193); got {spec.symbol!r}"
            )
        cik10 = cik_digits.zfill(10)
        ua = os.environ.get("SEC_EDGAR_USER_AGENT", "TesseraMarketData/0.5 (self-hosted)")
        params = {"metric": metric_filter} if metric_filter else {}
        return [
            HttpRequest(
                method="GET",
                url=f"{_BASE}/CIK{cik10}.json",
                endpoint="companyfacts",
                params=params,
                headers={"User-Agent": ua, "Accept": "application/json"},
                cost_units=1,
            )
        ]

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        payload = json.loads(raw_body.decode("utf-8"))
        gaap = payload.get("facts", {}).get("us-gaap", {})
        if not isinstance(gaap, dict) or not gaap:
            return ParseResult(records=[], empty_confirmed=True)

        wanted_metric = request.params.get("metric")
        records: list[dict[str, object]] = []
        for metric_name, metric_obj in gaap.items():
            if wanted_metric and metric_name != wanted_metric:
                continue
            units = metric_obj.get("units", {}) if isinstance(metric_obj, dict) else {}
            for unit_name, entries in units.items():
                if not isinstance(entries, list):
                    continue
                for item in entries:
                    end_s = item.get("end")
                    val = item.get("val")
                    form = item.get("form")
                    if not end_s or val is None or not form:
                        continue
                    try:
                        period_end = dt.date.fromisoformat(str(end_s)[:10])
                        filed_s = item.get("filed")
                        filed = dt.date.fromisoformat(str(filed_s)[:10]) if filed_s else None
                        norm_val = normalize_decimal(str(val))
                    except Exception:
                        continue
                    records.append(
                        {
                            "period_end": period_end,
                            "filed_date": filed,
                            "form": str(form),
                            "metric": metric_name,
                            "value": norm_val,
                            "unit": str(unit_name),
                        }
                    )
        return ParseResult(records=records, empty_confirmed=not records)
