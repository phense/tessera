"""Consolidation, deduplication, safe retirement, and offline EODHD receipt adoption."""

from tessera.consolidate.engine import (
    ConflictSample,
    ConsolidationEngine,
    ConsolidationReport,
    RetireReport,
)
from tessera.consolidate.eodhd_adopt import AdoptReport, adopt_eodhd_receipts

__all__ = [
    "AdoptReport",
    "ConflictSample",
    "ConsolidationEngine",
    "ConsolidationReport",
    "RetireReport",
    "adopt_eodhd_receipts",
]
