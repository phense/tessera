"""ECB Data Portal adapter: keyless SDMX csvdata with exact UNIT_MULT scaling (EC-13)."""

from __future__ import annotations

import csv
import datetime as dt
import io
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
    QuarantineRow,
    normalize_decimal,
)

__all__ = ["EcbAdapter"]

_BASE = "https://data-api.ecb.europa.eu/service/data"
_FLOW = re.compile(r"[A-Z][A-Z0-9_]{0,31}")
_KEY = re.compile(r"[A-Za-z0-9_]+(?:\.[A-Za-z0-9_+]*)*")
_MISSING_STATUS = frozenset({"H", "L", "M"})
_QUARTER = re.compile(r"(\d{4})-Q([1-4])")
_MONTH = re.compile(r"(\d{4})-(\d{2})")
_YEAR = re.compile(r"\d{4}")
_MULT = re.compile(r"-?\d{1,2}")


def _period_start(text: str, freq: str) -> dt.date | None:
    try:
        if freq in {"D", "B"}:
            return dt.date.fromisoformat(text)
        if freq == "M" and (m := _MONTH.fullmatch(text)):
            return dt.date(int(m[1]), int(m[2]), 1)
        if freq == "Q" and (q := _QUARTER.fullmatch(text)):
            return dt.date(int(q[1]), 3 * int(q[2]) - 2, 1)
        if freq == "A" and _YEAR.fullmatch(text):
            return dt.date(int(text), 1, 1)
    except ValueError:
        return None
    return None


class EcbAdapter:
    """European Central Bank Data Portal (e.g. EXR/D.USD.EUR.SP00.A)."""

    name = "ecb"
    credential_env = None
    capabilities = (
        Capability(
            model=DataModel.SERIES_OBSERVATIONS,
            interval=Interval.D1,
            asset_classes=(AssetClass.FX, AssetClass.MACRO),
            default_basis=PriceBasis.NONE,
            cost_units=1,
        ),
    )
    rate_limits = RateLimit(units_per_day=None, requests_per_minute=30, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        flow, sep, key = spec.symbol.partition("/")
        if not sep or not _FLOW.fullmatch(flow) or not _KEY.fullmatch(key):
            raise ValidationError(
                f"Invalid ECB series {spec.symbol!r}; "
                "expected <flow>/<key> e.g. EXR/D.USD.EUR.SP00.A"
            )
        params: dict[str, str] = {"format": "csvdata"}
        if spec.start is not None:
            params["startPeriod"] = spec.start.isoformat()
        if spec.end is not None:
            params["endPeriod"] = spec.end.isoformat()
        return [
            HttpRequest(
                method="GET",
                url=f"{_BASE}/{flow}/{key}",
                endpoint="csvdata",
                params=params,
                cost_units=1,
            )
        ]

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        text = raw_body.decode("utf-8-sig", "replace").strip()
        if not text:
            return ParseResult(records=[], empty_confirmed=True)
        reader = csv.DictReader(io.StringIO(text))
        records: list[dict[str, object]] = []
        bad: list[QuarantineRow] = []

        for idx, row in enumerate(reader):
            status = (row.get("OBS_STATUS") or "").strip().upper()
            raw_val = (row.get("OBS_VALUE") or "").strip()
            if not raw_val and status in _MISSING_STATUS:
                continue  # SDMX holiday / non-trading day — skip cleanly

            freq = (row.get("FREQ") or "D").strip().upper()
            obs_day = _period_start((row.get("TIME_PERIOD") or "").strip(), freq)
            mult_text = (row.get("UNIT_MULT") or "").strip()
            if mult_text and not _MULT.fullmatch(mult_text):
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        record_date=obs_day,
                        reason=f"invalid_unit_mult: {mult_text!r}",
                        raw_snippet=str(dict(row))[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            mult = int(mult_text) if mult_text else 0

            if obs_day is None or not raw_val:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        record_date=obs_day,
                        reason="missing_ecb_date_or_value",
                        raw_snippet=str(dict(row))[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue

            try:
                scaled = normalize_decimal(raw_val, scale_exp=mult)
            except ValidationError as exc:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        record_date=obs_day,
                        reason=f"ecb_decimal_error: {exc}",
                        raw_snippet=str(dict(row))[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue

            records.append(
                {
                    "obs_date": obs_day,
                    "value": scaled,
                    "unit": (row.get("UNIT") or "").strip() or None,
                }
            )

        return ParseResult(
            records=records,
            quarantined=bad,
            empty_confirmed=not records and not bad,
            source_notes="Source: ECB Data Portal",
        )
