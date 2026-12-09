"""Minimal, pure Adapter protocol and dynamic registry (UML 01)."""

from __future__ import annotations

import datetime as dt
from dataclasses import dataclass, field
from importlib.metadata import entry_points
from typing import Any, Protocol, runtime_checkable

from tessera.errors import AdapterError
from tessera.models import AssetClass, DataModel, Interval, PriceBasis, QuarantineRow

__all__ = [
    "Adapter",
    "AdapterRegistry",
    "Capability",
    "FetchSpec",
    "HttpRequest",
    "ParseResult",
    "RateLimit",
    "ResponseMeta",
]


@dataclass(frozen=True, slots=True)
class Capability:
    """One data product an adapter can supply."""

    model: DataModel
    interval: Interval
    asset_classes: tuple[AssetClass, ...]
    default_basis: PriceBasis = PriceBasis.RAW
    supports_bulk: bool = False
    cost_units: int = 1


@dataclass(frozen=True, slots=True)
class RateLimit:
    """Provider quota limits enforced by the central transport."""

    units_per_day: int | None = None
    requests_per_minute: int | None = None
    quota_reset_tz: str = "UTC"


@dataclass(frozen=True, slots=True)
class FetchSpec:
    """High-level request handed to an adapter to build provider HTTP requests."""

    symbol: str
    model: DataModel
    interval: Interval
    asset_class: AssetClass = AssetClass.EQUITY
    start: dt.date | None = None
    end: dt.date | None = None
    extra: dict[str, str] = field(default_factory=dict)


@dataclass(frozen=True, slots=True)
class HttpRequest:
    """Pure HTTP request description returned by an adapter (never carries raw secrets)."""

    method: str
    url: str
    endpoint: str
    params: dict[str, str] = field(default_factory=dict)
    headers: dict[str, str] = field(default_factory=dict)
    cost_units: int = 1
    auth_header_only: bool = True
    auth_param_name: str | None = None
    request_key: str | None = None

    def effective_key(self) -> str:
        """Stable key used for deduplicating same-day fetches (EC-01)."""
        if self.request_key:
            return self.request_key
        ordered = "&".join(f"{k}={v}" for k, v in sorted(self.params.items()))
        return f"{self.url}?{ordered}" if ordered else self.url


@dataclass(frozen=True, slots=True)
class ResponseMeta:
    """Transport metadata passed into Adapter.parse alongside raw body bytes."""

    status_code: int
    content_type: str
    captured_at: dt.datetime
    receipt_id: str


@dataclass(slots=True)
class ParseResult:
    """Parsed canonical records plus any quarantined rows or pagination follow-ups."""

    records: list[dict[str, Any]]
    quarantined: list[QuarantineRow] = field(default_factory=list)
    empty_confirmed: bool = False
    next_requests: list[HttpRequest] = field(default_factory=list)
    source_notes: str | None = None


@runtime_checkable
class Adapter(Protocol):
    """Pure, stateless provider adapter interface (UML 01)."""

    @property
    def name(self) -> str: ...

    @property
    def credential_env(self) -> str | None: ...

    @property
    def capabilities(self) -> tuple[Capability, ...]: ...

    @property
    def rate_limits(self) -> RateLimit: ...

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        """Translate a FetchSpec into one or more pure HttpRequests."""
        ...

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        """Parse raw provider response bytes into canonical records."""
        ...


class AdapterRegistry:
    """Registry supporting built-in and entry-point plugin adapters."""

    def __init__(self) -> None:
        self._adapters: dict[str, Adapter] = {}

    def register(self, adapter: Adapter) -> None:
        key = adapter.name.strip().lower()
        self._adapters[key] = adapter

    def get(self, name: str) -> Adapter:
        key = name.strip().lower()
        if key not in self._adapters:
            known = ", ".join(sorted(self._adapters)) or "(none)"
            raise AdapterError(f"Unknown adapter {name!r} (registered: {known})")
        return self._adapters[key]

    def list_adapters(self) -> list[Adapter]:
        return [self._adapters[k] for k in sorted(self._adapters)]

    def load_entry_points(self) -> None:
        """Discover third-party adapters registered under the `tessera.adapters` entry-point."""
        for ep in entry_points(group="tessera.adapters"):
            loaded = ep.load()
            instance = loaded() if isinstance(loaded, type) else loaded
            if isinstance(instance, Adapter):
                self.register(instance)
