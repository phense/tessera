"""Row-level validation & quarantine splitting (EC-04)."""

from __future__ import annotations

import datetime as dt
import json
import math
from collections.abc import Mapping, Sequence
from typing import Any

from tessera.models import QuarantineRow, normalize_decimal

__all__ = ["validate_daily_bars", "validate_series_observations"]


def _finite_float(val: Any) -> float | None:
    if val is None or isinstance(val, bool):
        return None
    try:
        f = float(val)
    except (TypeError, ValueError):
        return None
    return f if math.isfinite(f) else None


def _parse_day(val: Any) -> dt.date | None:
    if isinstance(val, dt.date) and not isinstance(val, dt.datetime):
        return val
    if isinstance(val, str):
        try:
            return dt.date.fromisoformat(val[:10])
        except ValueError:
            return None
    return None


def validate_daily_bars(
    records: Sequence[Mapping[str, Any]],
    *,
    dataset_id: str,
    receipt_id: str,
    captured_at: dt.datetime,
) -> tuple[list[dict[str, Any]], list[QuarantineRow]]:
    """Split raw daily bar dicts into valid rows and QuarantineRows (EC-04)."""
    valid: list[dict[str, Any]] = []
    quarantined: list[QuarantineRow] = []

    for idx, rec in enumerate(records):
        day = _parse_day(rec.get("session") or rec.get("date"))
        o = _finite_float(rec.get("open"))
        h = _finite_float(rec.get("high"))
        lo = _finite_float(rec.get("low"))
        c = _finite_float(rec.get("close"))
        v = _finite_float(rec.get("volume", 0.0))
        adj_raw = rec.get("adjusted_close")
        adj = None if adj_raw is None else _finite_float(adj_raw)

        reason: str | None = None
        if day is None:
            reason = "missing_or_invalid_session"
        elif None in (o, h, lo, c, v):
            reason = "non_finite_ohlcv"
        else:
            assert o is not None and h is not None and lo is not None
            assert c is not None and v is not None
            if o == 0.0 and h == 0.0 and lo == 0.0 and c == 0.0:
                reason = "all_zero_ohlc"
            elif o < 0 or h < 0 or lo < 0 or c < 0:
                reason = "negative_price"
            elif h < max(o, c) or lo > min(o, c) or lo > h:
                reason = "inconsistent_ohlc_bounds"
            elif v < 0:
                reason = "negative_volume"
            elif adj_raw is not None and adj is None:
                reason = "non_finite_adjusted_close"

        if reason is not None:
            quarantined.append(
                QuarantineRow(
                    receipt_id=receipt_id,
                    dataset_id=dataset_id,
                    row_index=idx,
                    record_date=day,
                    reason=reason,
                    raw_snippet=json.dumps(dict(rec), default=str)[:300],
                    recorded_at=captured_at,
                )
            )
            continue

        assert day is not None and o is not None and h is not None
        assert lo is not None and c is not None and v is not None
        valid.append(
            {
                "session": day,
                "open": o,
                "high": h,
                "low": lo,
                "close": c,
                "volume": v,
                "adjusted_close": adj,
                "volume_split_adjusted": bool(rec.get("volume_split_adjusted", False)),
                "receipt_id": receipt_id,
                "captured_at": captured_at,
            }
        )
    return valid, quarantined


def validate_series_observations(
    records: Sequence[Mapping[str, Any]],
    *,
    dataset_id: str,
    receipt_id: str,
    captured_at: dt.datetime,
) -> tuple[list[dict[str, Any]], list[QuarantineRow]]:
    """Validate macro/index series observations with exact Decimal normalization."""
    valid: list[dict[str, Any]] = []
    quarantined: list[QuarantineRow] = []

    for idx, rec in enumerate(records):
        day = _parse_day(rec.get("obs_date") or rec.get("date"))
        raw_val = rec.get("value")
        if day is None or raw_val is None:
            quarantined.append(
                QuarantineRow(
                    receipt_id=receipt_id,
                    dataset_id=dataset_id,
                    row_index=idx,
                    record_date=day,
                    reason="missing_date_or_value",
                    raw_snippet=json.dumps(dict(rec), default=str)[:300],
                    recorded_at=captured_at,
                )
            )
            continue
        try:
            norm = normalize_decimal(str(raw_val) if isinstance(raw_val, float) else raw_val)
        except Exception:
            quarantined.append(
                QuarantineRow(
                    receipt_id=receipt_id,
                    dataset_id=dataset_id,
                    row_index=idx,
                    record_date=day,
                    reason="invalid_decimal_value",
                    raw_snippet=json.dumps(dict(rec), default=str)[:300],
                    recorded_at=captured_at,
                )
            )
            continue

        valid.append(
            {
                "obs_date": day,
                "value": norm,
                "unit": rec.get("unit"),
                "release_date": _parse_day(rec.get("release_date")),
                "receipt_id": receipt_id,
                "captured_at": captured_at,
            }
        )
    return valid, quarantined
