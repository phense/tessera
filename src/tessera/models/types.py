"""Canonical domain enums, identifiers, and immutable value objects."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from enum import StrEnum
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    import pyarrow as pa

    from tessera.models.ratios import Ratio

__all__ = [
    "AppliedSplit",
    "AssetClass",
    "ChangeType",
    "CorporateAction",
    "DataChange",
    "DataModel",
    "Dataset",
    "FrozenSnapshot",
    "Interval",
    "ListingStatus",
    "LocationStatus",
    "ParseStatus",
    "PartitionLocation",
    "PriceBasis",
    "QuarantineRow",
    "ReadResult",
    "Receipt",
    "StorageTier",
    "SubStatus",
    "make_dataset_id",
]


class AssetClass(StrEnum):
    """Separates instruments so cash indexes, ETFs, futures, and options never collide (EC-06)."""

    EQUITY = "equity"
    ETF = "etf"
    CASH_INDEX = "cash_index"
    FUTURE = "future"
    OPTION = "option"
    FX = "fx"
    MACRO = "macro"
    FUNDAMENTAL = "fundamental"


class DataModel(StrEnum):
    """Canonical data family stored in Tessera."""

    DAILY_BARS = "daily_bars"
    INTRADAY_BARS = "intraday_bars"
    OPTION_CHAINS = "option_chains"
    CORPORATE_ACTIONS = "corporate_actions"
    SERIES_OBSERVATIONS = "series_observations"
    FUNDAMENTALS = "fundamentals"
    LISTINGS = "listings"


class Interval(StrEnum):
    """Time resolution or cadence of records."""

    D1 = "1d"
    M1 = "1min"
    M2 = "2min"
    M5 = "5min"
    S30 = "30s"
    TICK = "tick"
    EOD = "eod"
    EVENT = "event"
    QUARTERLY = "quarterly"
    SNAPSHOT = "snapshot"


class PriceBasis(StrEnum):
    """Price adjustment basis."""

    RAW = "raw"
    SPLIT_ONLY = "split_only"
    PROVIDER_ADJUSTED = "provider_adjusted"
    NONE = "none"


class StorageTier(StrEnum):
    """Where a dataset's rows currently reside."""

    WARM_DB = "warm_db"
    COLD_PARQUET = "cold_parquet"
    HYBRID = "hybrid"
    EXTERNAL_READONLY = "external_readonly"


class ParseStatus(StrEnum):
    """Outcome of parsing a raw provider receipt."""

    OK = "ok"
    PARTIAL = "partial"
    EMPTY = "empty"
    REJECTED = "rejected"


class ChangeType(StrEnum):
    """Audited mutation types in data_changes."""

    CORRECTION = "correction"
    SPLIT_ADDED = "split_added"
    DIVIDEND_ADDED = "dividend_added"
    DELISTING = "delisting"
    ARCHIVE_MOVE = "archive_move"


class SubStatus(StrEnum):
    """Lifecycle status of a subscription entry."""

    ACTIVE = "active"
    PAUSED = "paused"
    RETIRED = "retired"


class ListingStatus(StrEnum):
    """Survivorship-safe listing status (absent bars never imply delisting)."""

    ACTIVE = "active"
    DELISTED_REPORTED = "delisted_reported"
    DELISTED_CONFIRMED = "delisted_confirmed"


class LocationStatus(StrEnum):
    """Status of a partition location entry."""

    ACTIVE = "active"
    OFFLINE = "offline"
    RETIRED = "retired"


def make_dataset_id(
    source: str,
    model: DataModel | str,
    interval: Interval | str,
    asset_class: AssetClass | str,
    symbol: str,
) -> str:
    """Build the canonical, unambiguous dataset identifier."""
    m = DataModel(model).value
    iv = Interval(interval).value
    ac = AssetClass(asset_class).value
    src = source.strip().lower()
    sym = symbol.strip()
    return f"{src}:{m}:{iv}:{ac}:{sym}"


@dataclass(frozen=True, slots=True)
class Dataset:
    """One logical time series or collection tracked in the catalog."""

    dataset_id: str
    source: str
    symbol: str
    asset_class: AssetClass
    model: DataModel
    interval: Interval
    basis: PriceBasis = PriceBasis.RAW
    calendar: str | None = None
    currency: str | None = None
    storage_tier: StorageTier = StorageTier.WARM_DB
    first_date: dt.date | None = None
    last_date: dt.date | None = None
    row_count: int = 0
    pin_warm: bool = False
    last_accessed_at: dt.datetime | None = None
    updated_at: dt.datetime | None = None


@dataclass(frozen=True, slots=True)
class Receipt:
    """Immutable metadata for a stored raw provider response."""

    receipt_id: str
    source: str
    endpoint: str
    request_key: str
    captured_at: dt.datetime
    http_status: int
    sha256: str
    body_bytes: int
    file_path: str
    parse_status: ParseStatus = ParseStatus.OK


@dataclass(frozen=True, slots=True)
class CorporateAction:
    """Split, reverse split, stock dividend, cash dividend, or spinoff event."""

    dataset_id: str
    event_key: str
    action_type: str
    ex_date: dt.date
    ratio_num: int | None = None
    ratio_den: int | None = None
    cash_amount: str | None = None
    currency: str | None = None
    declaration_date: dt.date | None = None
    pay_date: dt.date | None = None
    receipt_id: str = ""
    captured_at: dt.datetime | None = None


@dataclass(frozen=True, slots=True)
class AppliedSplit:
    """Traceability record of one split applied during a split_only read."""

    event_key: str
    ex_date: dt.date
    ratio: Ratio
    receipt_id: str


@dataclass(frozen=True, slots=True)
class DataChange:
    """Compact audit record explaining why a value or tier changed."""

    dataset_id: str
    record_key: str
    change_type: ChangeType
    new_receipt_id: str
    reason: str
    recorded_at: dt.datetime
    field_name: str | None = None
    old_value: str | None = None
    new_value: str | None = None
    old_receipt_id: str | None = None
    change_id: int | None = None


@dataclass(frozen=True, slots=True)
class QuarantineRow:
    """Invalid provider row kept for diagnosis without corrupting stored series."""

    receipt_id: str
    row_index: int
    reason: str
    raw_snippet: str
    dataset_id: str | None = None
    record_date: dt.date | None = None
    recorded_at: dt.datetime | None = None


@dataclass(frozen=True, slots=True)
class PartitionLocation:
    """Physical location of a warm, archived Parquet, or external partition."""

    dataset_id: str
    tier: StorageTier
    partition_key: str
    file_path: str | None = None
    file_sha256: str | None = None
    min_date: dt.date | None = None
    max_date: dt.date | None = None
    row_count: int = 0
    status: LocationStatus = LocationStatus.ACTIVE
    verified_at: dt.datetime | None = None
    location_id: int | None = None


@dataclass(frozen=True, slots=True)
class FrozenSnapshot:
    """Immutable backtest input snapshot pinned on disk."""

    snapshot_id: str
    name: str
    created_at: dt.datetime
    basis: PriceBasis
    parquet_path: str
    manifest_path: str
    sha256: str
    row_count: int
    datasets: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class ReadResult:
    """Result of a unified read across warm DB and cold Parquet."""

    table: pa.Table
    dataset_id: str
    basis: PriceBasis
    applied_splits: tuple[AppliedSplit, ...] = ()
    missing_sessions: tuple[dt.date, ...] = ()
    tiers_read: tuple[StorageTier, ...] = ()
    receipt_ids: tuple[str, ...] = ()
    metadata: dict[str, Any] = field(default_factory=dict)

    def to_pandas(self) -> Any:
        """Convert Arrow table to pandas DataFrame (requires optional `pandas` extra)."""
        try:
            import pandas as _pd  # noqa: F401
        except ImportError as exc:
            raise ImportError("Install `tessera-data[pandas]` to use to_pandas()") from exc
        return self.table.to_pandas()

    def to_polars(self) -> Any:
        """Convert Arrow table to polars DataFrame (requires optional `polars` extra)."""
        try:
            import polars as pl
        except ImportError as exc:
            raise ImportError("Install `tessera-data[polars]` to use to_polars()") from exc
        return pl.from_arrow(self.table)
