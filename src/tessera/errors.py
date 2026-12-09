"""Clean, compact exception hierarchy for Tessera v0.5."""

from __future__ import annotations

import datetime as dt

__all__ = [
    "AdapterError",
    "AmbiguousDatasetError",
    "ArchiveOfflineError",
    "ConfigError",
    "DatasetNotFoundError",
    "IncompleteCoverageError",
    "QuotaExceededError",
    "SnapshotIntegrityError",
    "StorageError",
    "TesseraError",
    "ValidationError",
]


class TesseraError(Exception):
    """Base error for all Tessera failures."""


class ConfigError(TesseraError):
    """Missing, unreadable, or invalid configuration or data-home path."""


class StorageError(TesseraError):
    """Database, Parquet, or tiering storage failure."""


class ArchiveOfflineError(StorageError):
    """Configured archive or external root is unmounted, missing, or timed out."""


class DatasetNotFoundError(TesseraError):
    """Requested dataset was not found in the catalog."""

    def __init__(self, message: str, suggestions: tuple[str, ...] = ()) -> None:
        self.suggestions = suggestions
        super().__init__(message)


class AmbiguousDatasetError(TesseraError):
    """Query matched multiple datasets; caller must narrow source/model/interval/asset_class."""

    def __init__(self, message: str, matches: tuple[str, ...] = ()) -> None:
        self.matches = matches
        super().__init__(message)


class IncompleteCoverageError(TesseraError):
    """Strict read failed because expected trading sessions are missing."""

    def __init__(self, dataset_id: str, missing_sessions: tuple[dt.date, ...]) -> None:
        self.dataset_id = dataset_id
        self.missing_sessions = missing_sessions
        preview = ", ".join(d.isoformat() for d in missing_sessions[:5])
        suffix = f" (+{len(missing_sessions) - 5} more)" if len(missing_sessions) > 5 else ""
        super().__init__(
            f"Incomplete coverage for {dataset_id}: {len(missing_sessions)} missing session(s) "
            f"[{preview}{suffix}]"
        )


class ValidationError(TesseraError):
    """Invalid input, decimal, ratio, or schema mismatch."""


class QuotaExceededError(TesseraError):
    """Provider quota exhausted or cooldown active."""

    def __init__(self, source: str, message: str, retry_after_s: float | None = None) -> None:
        self.source = source
        self.retry_after_s = retry_after_s
        super().__init__(message)


class AdapterError(TesseraError):
    """Provider adapter request or response failure."""


class SnapshotIntegrityError(StorageError):
    """Frozen snapshot SHA-256 verification failed or manifest is corrupt."""
