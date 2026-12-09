"""Catalog discovery, external root scanning, overlap detection, and DATA_MAP.md."""

from tessera.catalog.datamap import render_data_map, write_data_map
from tessera.catalog.scanner import (
    OverlapGroup,
    ScanReport,
    detect_overlaps,
    register_legacy_root,
)

__all__ = [
    "OverlapGroup",
    "ScanReport",
    "detect_overlaps",
    "register_legacy_root",
    "render_data_map",
    "write_data_map",
]
