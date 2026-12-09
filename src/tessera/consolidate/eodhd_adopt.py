"""Offline adoption of existing EODHD .json.gz receipts with zero network calls."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path

from tessera.adapters.base import HttpRequest
from tessera.adapters.eodhd import EodhdAdapter
from tessera.ingest.pipeline import IngestPipeline, RunSummary
from tessera.ingest.receipts import decompress_gzip_all
from tessera.models import (
    AssetClass,
    DataModel,
    Dataset,
    Interval,
    PriceBasis,
    make_dataset_id,
)
from tessera.storage.db import CatalogDB

__all__ = ["AdoptReport", "adopt_eodhd_receipts"]


@dataclass(slots=True)
class AdoptReport:
    """Summary of offline EODHD receipt adoption."""

    adopted: int = 0
    skipped_duplicate: int = 0
    rows_written: int = 0
    quarantined: int = 0
    empty: int = 0
    errors: list[str] = field(default_factory=list)


def _unwrap_receipt_envelope(
    raw_bytes: bytes, fallback_captured_at: dt.datetime
) -> tuple[bytes, dt.datetime]:
    """Unwrap legacy ``{"body": ..., "metadata": {...}}`` JSON envelopes if present."""
    try:
        parsed = json.loads(raw_bytes)
    except ValueError:
        return raw_bytes, fallback_captured_at
    if isinstance(parsed, dict) and "body" in parsed and isinstance(parsed.get("metadata"), dict):
        body = parsed["body"]
        meta = parsed["metadata"]
        captured_at = fallback_captured_at
        cap_raw = meta.get("captured_at")
        if isinstance(cap_raw, str):
            try:
                parsed_dt = dt.datetime.fromisoformat(cap_raw)
                captured_at = (
                    parsed_dt.astimezone(dt.UTC)
                    if parsed_dt.tzinfo is not None
                    else parsed_dt.replace(tzinfo=dt.UTC)
                )
            except ValueError:
                pass
        if isinstance(body, str):
            return body.encode("utf-8"), captured_at
        if isinstance(body, (list, dict)):
            return json.dumps(body).encode("utf-8"), captured_at
    return raw_bytes, fallback_captured_at


def _infer_asset_and_calendar(
    symbol: str, endpoint: str
) -> tuple[DataModel, Interval, AssetClass, str | None]:
    upper = symbol.upper()
    if endpoint in ("splits", "div"):
        return DataModel.CORPORATE_ACTIONS, Interval.EVENT, AssetClass.EQUITY, None
    if endpoint == "index_eod" or upper.endswith(".INDX"):
        return DataModel.SERIES_OBSERVATIONS, Interval.D1, AssetClass.CASH_INDEX, None
    if upper.endswith(".FOREX"):
        return DataModel.DAILY_BARS, Interval.D1, AssetClass.FX, None
    if upper.endswith(".XETRA"):
        return DataModel.DAILY_BARS, Interval.D1, AssetClass.EQUITY, "XETR"
    return DataModel.DAILY_BARS, Interval.D1, AssetClass.EQUITY, "XNYS"


def adopt_eodhd_receipts(
    db: CatalogDB,
    pipeline: IngestPipeline,
    items: Sequence[tuple[Path | str, str, str, dt.datetime]],
) -> AdoptReport:
    """Adopt local EODHD ``.json.gz`` receipts idempotently without network calls.

    Each item is ``(file_path, symbol, endpoint, captured_at_utc)`` where endpoint is
    ``eod``, ``index_eod``, ``splits``, or ``div``.
    """
    adapter = EodhdAdapter()
    report = AdoptReport()

    for raw_path, symbol, endpoint, captured_at in items:
        fpath = Path(raw_path)
        try:
            raw_bytes, effective_captured_at = _unwrap_receipt_envelope(
                decompress_gzip_all(fpath.read_bytes()), captured_at
            )
            sha = hashlib.sha256(raw_bytes).hexdigest()
            with db.read() as conn:
                exists = conn.execute(
                    "SELECT 1 FROM receipts "
                    "WHERE source = 'eodhd' AND endpoint = ? AND sha256 = ? LIMIT 1",
                    (endpoint, sha),
                ).fetchone()
            if exists is not None:
                report.skipped_duplicate += 1
                continue

            model, interval, asset_cls, cal = _infer_asset_and_calendar(symbol, endpoint)
            ds_id = make_dataset_id("eodhd", model, interval, asset_cls, symbol)
            ds = db.get_dataset(ds_id) or Dataset(
                dataset_id=ds_id,
                source="eodhd",
                symbol=symbol,
                asset_class=asset_cls,
                model=model,
                interval=interval,
                basis=PriceBasis.RAW if model == DataModel.DAILY_BARS else PriceBasis.NONE,
                calendar=cal,
            )
            req = HttpRequest(
                method="GET",
                url=f"https://eodhd.com/api/{endpoint}/{symbol}",
                endpoint=endpoint,
                params={"fmt": "json"},
                request_key=f"adopt:{ds_id}:{endpoint}:{sha[:16]}",
            )
            sub_summary = RunSummary()
            pipeline.ingest_raw_response(
                adapter=adapter,
                request=req,
                raw_body=raw_bytes,
                http_status=200,
                content_type="application/json",
                captured_at=effective_captured_at,
                ds=ds,
                summary=sub_summary,
                dedup_key=req.request_key,
            )
            report.adopted += 1
            report.rows_written += sub_summary.rows_written
            report.quarantined += sub_summary.quarantined
            report.empty += sub_summary.empty
        except Exception as exc:
            report.errors.append(f"{fpath}: {exc}")

    return report
