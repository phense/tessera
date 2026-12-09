"""Canonical Apache Arrow schemas and exact decimal normalization."""

from __future__ import annotations

from decimal import Decimal, InvalidOperation
from typing import Final

import pyarrow as pa

from tessera.errors import ValidationError
from tessera.models.types import DataModel

__all__ = [
    "CORPORATE_ACTIONS_SCHEMA",
    "DAILY_BARS_SCHEMA",
    "FUNDAMENTALS_SCHEMA",
    "INTRADAY_BARS_SCHEMA",
    "LISTINGS_SCHEMA",
    "OPTION_CHAINS_SCHEMA",
    "SCHEMAS_BY_MODEL",
    "SERIES_OBSERVATIONS_SCHEMA",
    "normalize_decimal",
]

_UTC_TS: Final = pa.timestamp("us", tz="UTC")
_MAX_DECIMAL_EXPONENT: Final = 400

DAILY_BARS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("session", pa.date32(), nullable=False),
        pa.field("open", pa.float64(), nullable=False),
        pa.field("high", pa.float64(), nullable=False),
        pa.field("low", pa.float64(), nullable=False),
        pa.field("close", pa.float64(), nullable=False),
        pa.field("volume", pa.float64(), nullable=False),
        pa.field("adjusted_close", pa.float64(), nullable=True),
        pa.field("volume_split_adjusted", pa.bool_(), nullable=False),
        pa.field("receipt_id", pa.string(), nullable=False),
        pa.field("captured_at", _UTC_TS, nullable=False),
    ]
)

INTRADAY_BARS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("timestamp", _UTC_TS, nullable=False),
        pa.field("open", pa.float64(), nullable=False),
        pa.field("high", pa.float64(), nullable=False),
        pa.field("low", pa.float64(), nullable=False),
        pa.field("close", pa.float64(), nullable=False),
        pa.field("volume", pa.float64(), nullable=False),
        pa.field("vwap", pa.float64(), nullable=True),
        pa.field("trades", pa.int64(), nullable=True),
    ]
)

OPTION_CHAINS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("timestamp", _UTC_TS, nullable=False),
        pa.field("underlying", pa.string(), nullable=False),
        pa.field("expiration", pa.date32(), nullable=False),
        pa.field("strike", pa.float64(), nullable=False),
        pa.field("right", pa.string(), nullable=False),
        pa.field("bid", pa.float64(), nullable=True),
        pa.field("ask", pa.float64(), nullable=True),
        pa.field("last", pa.float64(), nullable=True),
        pa.field("volume", pa.float64(), nullable=True),
        pa.field("open_interest", pa.float64(), nullable=True),
        pa.field("iv", pa.float64(), nullable=True),
        pa.field("delta", pa.float64(), nullable=True),
        pa.field("underlying_price", pa.float64(), nullable=True),
    ]
)

CORPORATE_ACTIONS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("event_key", pa.string(), nullable=False),
        pa.field("action_type", pa.string(), nullable=False),
        pa.field("ex_date", pa.date32(), nullable=False),
        pa.field("ratio_num", pa.int64(), nullable=True),
        pa.field("ratio_den", pa.int64(), nullable=True),
        pa.field("cash_amount", pa.string(), nullable=True),
        pa.field("currency", pa.string(), nullable=True),
        pa.field("declaration_date", pa.date32(), nullable=True),
        pa.field("pay_date", pa.date32(), nullable=True),
        pa.field("receipt_id", pa.string(), nullable=False),
        pa.field("captured_at", _UTC_TS, nullable=False),
    ]
)

SERIES_OBSERVATIONS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("obs_date", pa.date32(), nullable=False),
        pa.field("value", pa.string(), nullable=False),
        pa.field("unit", pa.string(), nullable=True),
        pa.field("release_date", pa.date32(), nullable=True),
        pa.field("receipt_id", pa.string(), nullable=False),
        pa.field("captured_at", _UTC_TS, nullable=False),
    ]
)

FUNDAMENTALS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("period_end", pa.date32(), nullable=False),
        pa.field("filed_date", pa.date32(), nullable=True),
        pa.field("form", pa.string(), nullable=False),
        pa.field("metric", pa.string(), nullable=False),
        pa.field("value", pa.string(), nullable=False),
        pa.field("unit", pa.string(), nullable=False),
        pa.field("receipt_id", pa.string(), nullable=False),
    ]
)

LISTINGS_SCHEMA: Final[pa.Schema] = pa.schema(
    [
        pa.field("symbol", pa.string(), nullable=False),
        pa.field("exchange", pa.string(), nullable=False),
        pa.field("asset_type", pa.string(), nullable=False),
        pa.field("currency", pa.string(), nullable=False),
        pa.field("start_date", pa.date32(), nullable=True),
        pa.field("end_date", pa.date32(), nullable=True),
        pa.field("receipt_id", pa.string(), nullable=False),
    ]
)

SCHEMAS_BY_MODEL: Final[dict[DataModel, pa.Schema]] = {
    DataModel.DAILY_BARS: DAILY_BARS_SCHEMA,
    DataModel.INTRADAY_BARS: INTRADAY_BARS_SCHEMA,
    DataModel.OPTION_CHAINS: OPTION_CHAINS_SCHEMA,
    DataModel.CORPORATE_ACTIONS: CORPORATE_ACTIONS_SCHEMA,
    DataModel.SERIES_OBSERVATIONS: SERIES_OBSERVATIONS_SCHEMA,
    DataModel.FUNDAMENTALS: FUNDAMENTALS_SCHEMA,
    DataModel.LISTINGS: LISTINGS_SCHEMA,
}


def normalize_decimal(value: str | Decimal | int, *, scale_exp: int = 0) -> str:
    """Normalize a decimal to canonical plain string form without exponent or trailing zeros.

    Also supports exact exponent scaling (e.g., ECB UNIT_MULT) without ambient context rounding
    or Overflow (EC-13).
    """
    if isinstance(value, bool) or not isinstance(value, (str, Decimal, int)):
        raise ValidationError(f"Expected decimal text, Decimal, or int, got {type(value).__name__}")
    try:
        dec = Decimal(value) if not isinstance(value, Decimal) else value
    except InvalidOperation as exc:
        raise ValidationError(f"Invalid decimal value {value!r}") from exc
    if not dec.is_finite():
        raise ValidationError(f"Non-finite decimal value {value!r}")

    sign, digits, exp = dec.as_tuple()
    if not isinstance(exp, int):
        raise ValidationError(f"Non-finite decimal exponent in {value!r}")
    new_exp = exp + scale_exp
    if abs(new_exp) > _MAX_DECIMAL_EXPONENT or len(digits) > _MAX_DECIMAL_EXPONENT:
        raise ValidationError(f"Decimal value {value!r} (scale {scale_exp}) exceeds bounds")
    scaled = Decimal((sign, digits, new_exp))
    if scaled == 0:
        return "0"
    text = format(scaled, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".")
    return "0" if text in ("-0", "") else text
