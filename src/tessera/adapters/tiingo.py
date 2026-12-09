"""Tiingo free supported-tickers universe adapter (delisted US cross-check, EC-03)."""

from __future__ import annotations

import csv
import datetime as dt
import io
import zipfile

from tessera.adapters.base import (
    Capability,
    FetchSpec,
    HttpRequest,
    ParseResult,
    RateLimit,
    ResponseMeta,
)
from tessera.models import AssetClass, DataModel, Interval, PriceBasis

__all__ = ["TiingoAdapter"]

_TICKERS_ZIP_URL = "https://apimedia.tiingo.com/docs/tiingo/daily/supported_tickers.zip"


def _opt_date(text: str | None) -> dt.date | None:
    if not text or not text.strip():
        return None
    try:
        return dt.date.fromisoformat(text.strip()[:10])
    except ValueError:
        return None


class TiingoAdapter:
    """Keyless Tiingo supported_tickers.zip adapter for US active/delisted universe verification."""

    name = "tiingo"
    credential_env = None
    capabilities = (
        Capability(
            model=DataModel.LISTINGS,
            interval=Interval.SNAPSHOT,
            asset_classes=(AssetClass.EQUITY, AssetClass.ETF),
            default_basis=PriceBasis.NONE,
            supports_bulk=True,
            cost_units=1,
        ),
    )
    rate_limits = RateLimit(units_per_day=None, requests_per_minute=10, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        return [
            HttpRequest(
                method="GET",
                url=_TICKERS_ZIP_URL,
                endpoint="supported_tickers",
                params={"scope": spec.symbol or "US"},
                cost_units=1,
            )
        ]

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        if raw_body[:2] == b"PK":
            with zipfile.ZipFile(io.BytesIO(raw_body)) as zf:
                csv_name = next(
                    (n for n in zf.namelist() if n.lower().endswith(".csv")), zf.namelist()[0]
                )
                text = zf.read(csv_name).decode("utf-8-sig", "replace")
        else:
            text = raw_body.decode("utf-8-sig", "replace")

        reader = csv.DictReader(io.StringIO(text))
        records: list[dict[str, object]] = []
        for row in reader:
            sym = (row.get("ticker") or "").strip()
            if not sym:
                continue
            records.append(
                {
                    "symbol": sym,
                    "exchange": (row.get("exchange") or "").strip() or None,
                    "asset_type": (row.get("assetType") or "").strip() or None,
                    "currency": (row.get("priceCurrency") or "").strip() or None,
                    "start_date": _opt_date(row.get("startDate")),
                    "end_date": _opt_date(row.get("endDate")),
                }
            )
        return ParseResult(records=records, empty_confirmed=not records)
