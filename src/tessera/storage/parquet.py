"""Canonical Parquet path resolution, atomic writes, and SHA-256 hashing."""

from __future__ import annotations

import hashlib
import os
import re
import uuid
from collections.abc import Mapping
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

from tessera.models.types import AssetClass, DataModel, Interval

__all__ = [
    "canonical_parquet_path",
    "sanitize_segment",
    "sha256_file",
    "write_parquet_atomic",
]

_SAFE_SEGMENT = re.compile(r"[^A-Za-z0-9._-]")


def sanitize_segment(value: str) -> str:
    """Turn a symbol/source into a safe single directory path segment."""
    cleaned = _SAFE_SEGMENT.sub("_", value.strip())
    if not cleaned or cleaned in (".", ".."):
        raise ValueError(f"Unsafe path segment: {value!r}")
    return cleaned


def canonical_parquet_path(
    archive_root: Path,
    *,
    model: DataModel,
    source: str,
    asset_class: AssetClass,
    symbol: str,
    year: int | None = None,
    month: int | None = None,
    interval: Interval | None = None,
) -> Path:
    """Build the canonical Hive-partitioned Parquet file path (UML 02)."""
    src = sanitize_segment(source.lower())
    cls = sanitize_segment(asset_class.value)
    sym = sanitize_segment(symbol)

    if model == DataModel.DAILY_BARS:
        if year is None:
            raise ValueError("daily_bars Parquet path requires year")
        return (
            archive_root
            / "daily_bars"
            / f"source={src}"
            / f"asset={cls}"
            / f"symbol={sym}"
            / f"year={year:04d}"
            / "data.parquet"
        )
    if model == DataModel.INTRADAY_BARS:
        if year is None or interval is None:
            raise ValueError("intraday_bars Parquet path requires interval and year")
        iv = sanitize_segment(interval.value)
        return (
            archive_root
            / "intraday_bars"
            / f"source={src}"
            / f"interval={iv}"
            / f"asset={cls}"
            / f"symbol={sym}"
            / f"year={year:04d}"
            / "data.parquet"
        )
    if model == DataModel.OPTION_CHAINS:
        if year is None or interval is None:
            raise ValueError("option_chains Parquet path requires interval and year")
        iv = sanitize_segment(interval.value)
        base = (
            archive_root
            / "option_chains"
            / f"source={src}"
            / f"interval={iv}"
            / f"underlying={sym}"
            / f"year={year:04d}"
        )
        if month is not None:
            return base / f"month={month:02d}" / "data.parquet"
        return base / "data.parquet"
    if model == DataModel.SERIES_OBSERVATIONS:
        if year is None:
            raise ValueError("series_observations Parquet path requires year")
        return (
            archive_root
            / "series_observations"
            / f"source={src}"
            / f"symbol={sym}"
            / f"year={year:04d}"
            / "data.parquet"
        )
    if model == DataModel.FUNDAMENTALS:
        return archive_root / "fundamentals" / f"source={src}" / f"symbol={sym}" / "facts.parquet"
    raise ValueError(f"Unsupported Parquet model: {model}")


def sha256_file(path: Path) -> str:
    """Compute hex SHA-256 of a file in streaming chunks."""
    digest = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(1 << 20):
            digest.update(chunk)
    return digest.hexdigest()


def write_parquet_atomic(
    table: pa.Table,
    target_path: Path,
    *,
    metadata: Mapping[str, str] | None = None,
    compression: str = "zstd",
) -> tuple[Path, str, int]:
    """Write an Arrow table to a temp Parquet file and atomically promote via os.replace (EC-07).

    Returns ``(target_path, sha256_hex, num_rows)``.
    """
    target_path.parent.mkdir(parents=True, exist_ok=True)
    if metadata:
        existing = dict(table.schema.metadata or {})
        for k, v in metadata.items():
            existing[k.encode("utf-8")] = v.encode("utf-8")
        table = table.replace_schema_metadata(existing)

    tmp_path = target_path.parent / f".{target_path.name}.{uuid.uuid4().hex}.tmp"
    try:
        pq.write_table(table, tmp_path, compression=compression)
        digest = sha256_file(tmp_path)
        os.replace(tmp_path, target_path)
    except Exception:
        if tmp_path.exists():
            tmp_path.unlink(missing_ok=True)
        raise
    return target_path, digest, table.num_rows
