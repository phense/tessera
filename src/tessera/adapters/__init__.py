"""Provider adapters and default registry (all 8 v0.5 provider families)."""

from tessera.adapters.base import (
    Adapter,
    AdapterRegistry,
    Capability,
    FetchSpec,
    HttpRequest,
    ParseResult,
    RateLimit,
    ResponseMeta,
)
from tessera.adapters.cboe import CboeAdapter
from tessera.adapters.ecb import EcbAdapter
from tessera.adapters.eodhd import EodhdAdapter
from tessera.adapters.fred_fed import FedAdapter, FredAdapter
from tessera.adapters.massive import MassiveAdapter
from tessera.adapters.nasdaq_splits import NasdaqSplitsAdapter
from tessera.adapters.sec_edgar import SecEdgarAdapter
from tessera.adapters.tiingo import TiingoAdapter

__all__ = [
    "Adapter",
    "AdapterRegistry",
    "Capability",
    "CboeAdapter",
    "EcbAdapter",
    "EodhdAdapter",
    "FedAdapter",
    "FetchSpec",
    "FredAdapter",
    "HttpRequest",
    "MassiveAdapter",
    "NasdaqSplitsAdapter",
    "ParseResult",
    "RateLimit",
    "ResponseMeta",
    "SecEdgarAdapter",
    "TiingoAdapter",
    "default_registry",
]


def default_registry(*, load_plugins: bool = True) -> AdapterRegistry:
    """Return an AdapterRegistry pre-populated with all built-in v0.5 adapters."""
    reg = AdapterRegistry()
    for adapter in (
        EodhdAdapter(),
        EcbAdapter(),
        FredAdapter(),
        FedAdapter(),
        CboeAdapter(),
        MassiveAdapter(),
        SecEdgarAdapter(),
        NasdaqSplitsAdapter(),
        TiingoAdapter(),
    ):
        reg.register(adapter)
    if load_plugins:
        reg.load_entry_points()
    return reg
