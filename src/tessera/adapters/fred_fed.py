"""FRED (keyed) and Federal Reserve H.10 (keyless) macro & dollar-index adapters."""

from __future__ import annotations

import datetime as dt
import json
import re
from html.parser import HTMLParser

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

__all__ = ["FedAdapter", "FredAdapter"]

_FRED_URL = "https://api.stlouisfed.org/fred/series/observations"
_FRED_SERIES = re.compile(r"[A-Za-z0-9_.-]{1,64}")

_FED_H10_URL = "https://www.federalreserve.gov/releases/h10/summary/jrxwtfb_nb.htm"
_H10_TITLE = "Nominal Broad Dollar Index - Daily Index"
_MONTHS = ("JAN", "FEB", "MAR", "APR", "MAY", "JUN", "JUL", "AUG", "SEP", "OCT", "NOV", "DEC")


class FredAdapter:
    """FRED REST API for macro/rate series (user supplies own FRED_API_KEY)."""

    name = "fred"
    credential_env = "FRED_API_KEY"
    capabilities = (
        Capability(
            model=DataModel.SERIES_OBSERVATIONS,
            interval=Interval.D1,
            asset_classes=(AssetClass.MACRO, AssetClass.FX),
            default_basis=PriceBasis.NONE,
            cost_units=1,
        ),
    )
    rate_limits = RateLimit(units_per_day=None, requests_per_minute=120, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        if not _FRED_SERIES.fullmatch(spec.symbol):
            raise ValidationError(f"Invalid FRED series_id {spec.symbol!r}")
        params: dict[str, str] = {"series_id": spec.symbol, "file_type": "json"}
        if spec.start is not None:
            params["observation_start"] = spec.start.isoformat()
        if spec.end is not None:
            params["observation_end"] = spec.end.isoformat()
        return [
            HttpRequest(
                method="GET",
                url=_FRED_URL,
                endpoint="observations",
                params=params,
                cost_units=1,
                auth_header_only=False,
                auth_param_name="api_key",
            )
        ]

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        payload = json.loads(raw_body.decode("utf-8"))
        obs = payload.get("observations")
        if not isinstance(obs, list) or not obs:
            return ParseResult(records=[], empty_confirmed=True)

        records: list[dict[str, object]] = []
        bad: list[QuarantineRow] = []
        for idx, item in enumerate(obs):
            raw_val = str(item.get("value", "")).strip()
            if raw_val in ("", "."):
                continue  # FRED marks missing observations with "."
            try:
                day = dt.date.fromisoformat(str(item["date"])[:10])
                norm = normalize_decimal(raw_val)
            except Exception as exc:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        reason=f"invalid_fred_row: {exc}",
                        raw_snippet=str(item)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            records.append({"obs_date": day, "value": norm, "unit": None})
        return ParseResult(
            records=records, quarantined=bad, empty_confirmed=not records and not bad
        )


class _H10TableParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.rows: list[list[str]] = []
        self._active = False
        self._done = False
        self._row: list[str] = []
        self._cell: list[str] | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag == "table" and not self._done:
            self._active = (dict(attrs).get("title") or "").strip() == _H10_TITLE
        if self._active and tag in ("td", "th"):
            self._cell = []

    def handle_data(self, data: str) -> None:
        if self._cell is not None:
            self._cell.append(data)

    def handle_endtag(self, tag: str) -> None:
        if not self._active:
            return
        if tag in ("th", "td") and self._cell is not None:
            self._row.append("".join(self._cell).strip())
            self._cell = None
        if tag in ("tr", "thead", "table") and self._row:
            self.rows.append(self._row)
            self._row = []
        if tag == "table":
            self._active = False
            self._done = True


def _parse_h10_date(text: str) -> dt.date:
    day_s, mon_s, yr_s = text.split("-")
    if len(yr_s) != 2 or not yr_s.isdigit():
        raise ValueError(f"Expected DD-MMM-YY date, got {text!r}")
    return dt.date(2000 + int(yr_s), _MONTHS.index(mon_s.upper()) + 1, int(day_s))


class FedAdapter:
    """Keyless Federal Reserve Board H.10 broad dollar index (DTWEXBGS)."""

    name = "fed"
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
    rate_limits = RateLimit(units_per_day=None, requests_per_minute=15, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        if spec.symbol.upper() != "DTWEXBGS":
            raise ValidationError(f"Fed H.10 adapter supports DTWEXBGS; got {spec.symbol!r}")
        return [HttpRequest(method="GET", url=_FED_H10_URL, endpoint="h10_history", cost_units=1)]

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        parser = _H10TableParser()
        parser.feed(raw_body.decode("utf-8-sig", "replace"))
        parser.close()
        if not parser.rows or parser.rows[0] != ["Date", "Rate"]:
            return ParseResult(
                records=[],
                quarantined=[
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=0,
                        reason="unexpected_h10_table",
                        raw_snippet=str(parser.rows[:2])[:200],
                        recorded_at=meta.captured_at,
                    )
                ],
            )
        records: list[dict[str, object]] = []
        bad: list[QuarantineRow] = []
        for idx, row in enumerate(parser.rows[1:]):
            if len(row) < 2:
                continue
            raw_val = row[1].strip()
            if raw_val in ("", "ND"):
                continue
            try:
                day = _parse_h10_date(row[0].strip())
                norm = normalize_decimal(raw_val)
            except Exception as exc:
                bad.append(
                    QuarantineRow(
                        receipt_id=meta.receipt_id,
                        row_index=idx,
                        reason=f"invalid_h10_row: {exc}",
                        raw_snippet=str(row)[:200],
                        recorded_at=meta.captured_at,
                    )
                )
                continue
            records.append({"obs_date": day, "value": norm, "unit": "index_2006_01_100"})
        return ParseResult(
            records=records, quarantined=bad, empty_confirmed=not records and not bad
        )
