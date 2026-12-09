"""Exact split ratios and split-only price/volume adjustments (EC-02)."""

from __future__ import annotations

import datetime as dt
import math
from collections.abc import Iterable, Sequence
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from fractions import Fraction
from typing import Final

import pyarrow as pa

from tessera.errors import ValidationError
from tessera.models.types import AppliedSplit, CorporateAction

__all__ = [
    "INT64_MAX",
    "Ratio",
    "apply_split_adjustments",
    "parse_ratio",
    "split_factor",
]

INT64_MAX: Final = 2**63 - 1
_MAX_EXPONENT: Final = 400
_SPLIT_TYPES: Final = frozenset({"split", "reverse_split", "stock_dividend"})


@dataclass(frozen=True, slots=True)
class Ratio:
    """Reduced positive fraction ``num / den`` representing new shares per old share."""

    num: int
    den: int

    def __post_init__(self) -> None:
        for name, term in (("num", self.num), ("den", self.den)):
            if type(term) is not int:
                raise ValidationError(f"ratio {name} must be an int, not {type(term).__name__}")
            if not 0 < term <= INT64_MAX:
                raise ValidationError(f"ratio {name} {term} is not a positive int64")
        if math.gcd(self.num, self.den) != 1:
            raise ValidationError(f"ratio {self.num}/{self.den} is not reduced")

    @property
    def fraction(self) -> Fraction:
        return Fraction(self.num, self.den)

    @property
    def is_forward(self) -> bool:
        return self.num > self.den


def _parse_term(value: str | Decimal | int, which: str) -> Fraction:
    if isinstance(value, bool) or not isinstance(value, (str, Decimal, int)):
        raise ValidationError(f"ratio {which} term must be decimal text, Decimal, or int")
    if isinstance(value, str):
        if not value or value != value.strip() or "_" in value:
            raise ValidationError(f"ratio {which} term {value!r} is not valid decimal text")
        try:
            num = Decimal(value)
        except InvalidOperation as exc:
            raise ValidationError(f"ratio {which} term {value!r} is not valid decimal") from exc
    else:
        num = Decimal(value) if isinstance(value, int) else value

    if not num.is_finite():
        raise ValidationError(f"ratio {which} term {value!r} is not finite")
    if num <= 0:
        raise ValidationError(f"ratio {which} term {value!r} must be positive")
    _sign, digits, exp = num.as_tuple()
    if (
        not isinstance(exp, int)
        or abs(num.adjusted()) > _MAX_EXPONENT
        or abs(exp) > _MAX_EXPONENT
        or len(digits) > _MAX_EXPONENT
    ):
        raise ValidationError(f"ratio {which} term {value!r} exceeds bounds")
    return Fraction(num)


def parse_ratio(new: str | Decimal | int, old: str | Decimal | int = 1) -> Ratio:
    """Parse ``new / old`` via exact Decimal/Fraction arithmetic into a reduced ``Ratio``."""
    quotient = _parse_term(new, "new") / _parse_term(old, "old")
    if quotient.numerator > INT64_MAX or quotient.denominator > INT64_MAX:
        raise ValidationError(f"ratio {new!r}/{old!r} overflows int64")
    return Ratio(quotient.numerator, quotient.denominator)


def split_factor(ratios: Iterable[Ratio]) -> Fraction:
    """Exact rational product of split ratios (1 for empty)."""
    factor = Fraction(1)
    for r in ratios:
        factor *= r.fraction
    return factor


def apply_split_adjustments(
    table: pa.Table,
    actions: Sequence[CorporateAction],
    *,
    reference_date: dt.date | None = None,
) -> tuple[pa.Table, tuple[AppliedSplit, ...]]:
    """Apply split events to a raw daily_bars Arrow table (EC-02).

    OHLC columns on sessions strictly before ``ex_date`` are divided by the exact split ratio.
    Volume is multiplied ONLY for splits not already reflected by the provider:
    - If ``volume_split_adjusted`` is False: multiplied by every split with ``ex_date > session``.
    - If ``volume_split_adjusted`` is True (e.g., EODHD @capture): multiplied only by splits
      whose ``ex_date`` is strictly after the row's ``captured_at.date()``.
    """
    if table.num_rows == 0 or not actions:
        return table, ()

    sessions: list[dt.date] = table.column("session").to_pylist()
    min_session = min(sessions)

    splits: list[tuple[CorporateAction, Ratio]] = []
    for act in actions:
        if act.action_type not in _SPLIT_TYPES:
            continue
        if act.ratio_num is None or act.ratio_den is None:
            continue
        if act.ex_date <= min_session:
            continue
        if reference_date is not None and act.ex_date > reference_date:
            continue
        g = math.gcd(act.ratio_num, act.ratio_den)
        splits.append((act, Ratio(act.ratio_num // g, act.ratio_den // g)))

    if not splits:
        return table, ()

    splits.sort(key=lambda item: item[0].ex_date)

    opens = table.column("open").to_pylist()
    highs = table.column("high").to_pylist()
    lows = table.column("low").to_pylist()
    closes = table.column("close").to_pylist()
    volumes = table.column("volume").to_pylist()
    vol_adj_flags: list[bool] = table.column("volume_split_adjusted").to_pylist()
    captured_ats: list[dt.datetime] = table.column("captured_at").to_pylist()

    new_open: list[float] = []
    new_high: list[float] = []
    new_low: list[float] = []
    new_close: list[float] = []
    new_vol: list[float] = []

    for i, sess in enumerate(sessions):
        price_ratios = [ratio for act, ratio in splits if act.ex_date > sess]
        if price_ratios:
            pf = float(split_factor(price_ratios))
            new_open.append(opens[i] / pf)
            new_high.append(highs[i] / pf)
            new_low.append(lows[i] / pf)
            new_close.append(closes[i] / pf)
        else:
            new_open.append(opens[i])
            new_high.append(highs[i])
            new_low.append(lows[i])
            new_close.append(closes[i])

        if vol_adj_flags[i]:
            cap_day = captured_ats[i].date()
            vol_ratios = [
                ratio for act, ratio in splits if act.ex_date > sess and act.ex_date > cap_day
            ]
        else:
            vol_ratios = price_ratios

        if vol_ratios:
            new_vol.append(volumes[i] * float(split_factor(vol_ratios)))
        else:
            new_vol.append(volumes[i])

    out = table
    for name, vals in (
        ("open", new_open),
        ("high", new_high),
        ("low", new_low),
        ("close", new_close),
        ("volume", new_vol),
    ):
        idx = out.schema.get_field_index(name)
        out = out.set_column(idx, out.schema.field(idx), pa.array(vals, type=pa.float64()))

    applied = tuple(
        AppliedSplit(
            event_key=act.event_key,
            ex_date=act.ex_date,
            ratio=ratio,
            receipt_id=act.receipt_id,
        )
        for act, ratio in splits
    )
    return out, applied
