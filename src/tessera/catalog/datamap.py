"""Auto-generated DATA_MAP.md for zero-mystery fresh-session discovery (G1)."""

from __future__ import annotations

import datetime as dt
import os
import uuid
from dataclasses import dataclass, field
from pathlib import Path

from tessera.catalog.scanner import detect_overlaps
from tessera.config import TesseraConfig
from tessera.models import StorageTier
from tessera.storage.db import CatalogDB

__all__ = ["render_data_map", "write_data_map"]


@dataclass(slots=True)
class _GroupStats:
    count: int = 0
    rows: int = 0
    first_date: dt.date | None = None
    last_date: dt.date | None = None
    samples: list[str] = field(default_factory=list)


def render_data_map(db: CatalogDB, config: TesseraConfig) -> str:
    """Render a crisp, agent- and human-readable Markdown catalog summary."""
    datasets = db.list_datasets()
    roots = db.list_external_roots()
    overlaps = detect_overlaps(db)
    now_iso = dt.datetime.now(dt.UTC).strftime("%Y-%m-%d %H:%M UTC")

    lines = [
        "# Tessera Data Map",
        "",
        f"*Generated: {now_iso} — do not hand-edit. Run `tessera find` for interactive search.*",
        "",
        f"- **Data home:** `{config.data_home}`",
        f"- **Archive root:** `{config.archive_root}`",
        f"- **Catalog DB:** `{config.catalog_path}`",
        f"- **Datasets tracked:** {len(datasets)}",
        f"- **External legacy roots:** {len(roots)}",
        f"- **Overlapping / duplicate groups:** {len(overlaps)}",
        "",
    ]

    if datasets:
        if len(datasets) <= 100:
            lines.extend(
                [
                    "## Datasets",
                    "",
                    "| Dataset ID | Symbol | Asset | Model | Interval | Tier | Coverage | Rows |",
                    "|---|---|---|---|---|---|---|---:|",
                ]
            )
            for ds in datasets:
                cov = (
                    f"{ds.first_date.isoformat()}..{ds.last_date.isoformat()}"
                    if ds.first_date and ds.last_date
                    else "—"
                )
                rows_str = (
                    "uncounted"
                    if (
                        ds.storage_tier == StorageTier.EXTERNAL_READONLY
                        and ds.row_count == 0
                        and ds.first_date is not None
                    )
                    else f"{ds.row_count:,}"
                )
                lines.append(
                    f"| `{ds.dataset_id}` | {ds.symbol} | {ds.asset_class.value} | "
                    f"{ds.model.value} | {ds.interval.value} | {ds.storage_tier.value} | "
                    f"{cov} | {rows_str} |"
                )
            lines.append("")
        else:
            # Summarize large catalogs by (source, model, interval, asset_class, tier)
            # so DATA_MAP.md stays compact and fast for fresh agent sessions.
            groups: dict[tuple[str, str, str, str, str], _GroupStats] = {}
            for ds in datasets:
                gkey = (
                    ds.source,
                    ds.model.value,
                    ds.interval.value,
                    ds.asset_class.value,
                    ds.storage_tier.value,
                )
                stats = groups.setdefault(gkey, _GroupStats())
                stats.count += 1
                stats.rows += ds.row_count
                if ds.first_date and (stats.first_date is None or ds.first_date < stats.first_date):
                    stats.first_date = ds.first_date
                if ds.last_date and (stats.last_date is None or ds.last_date > stats.last_date):
                    stats.last_date = ds.last_date
                if len(stats.samples) < 5:
                    stats.samples.append(ds.symbol)

            lines.extend(
                [
                    "## Catalog Summary (grouped; use `tessera find <symbol>` for specifics)",
                    "",
                    "| Source | Model | Interval | Asset | Tier | Datasets "
                    "| Coverage | Rows | Sample Symbols |",
                    "|---|---|---|---|---|---:|---|---:|---|",
                ]
            )
            for (src, mod, iv, ac, tier), stats in sorted(groups.items()):
                cov = (
                    f"{stats.first_date.isoformat()}..{stats.last_date.isoformat()}"
                    if stats.first_date and stats.last_date
                    else "—"
                )
                sym_preview = ", ".join(stats.samples) + (
                    ", …" if stats.count > len(stats.samples) else ""
                )
                lines.append(
                    f"| `{src}` | {mod} | {iv} | {ac} | {tier} | {stats.count:,} | "
                    f"{cov} | {stats.rows:,} | {sym_preview} |"
                )
            lines.append("")

    if roots:
        lines.extend(
            [
                "## External Legacy Roots",
                "",
                "| Root ID | Kind | Status | Path |",
                "|---|---|---|---|",
            ]
        )
        for r in roots:
            lines.append(f"| `{r['root_id']}` | {r['kind']} | {r['status']} | `{r['path']}` |")
        lines.append("")

    if overlaps:
        lines.extend(
            [
                "## Detected Overlaps (Multi-Source / Consolidation Candidates)",
                "",
            ]
        )
        if len(overlaps) <= 25:
            lines.extend(
                [
                    "| Symbol | Model | Interval | Asset | Datasets |",
                    "|---|---|---|---|---|",
                ]
            )
            for ov in overlaps:
                ds_list = ", ".join(f"`{d}`" for d in ov.dataset_ids)
                lines.append(
                    f"| {ov.symbol} | {ov.model.value} | {ov.interval.value} | "
                    f"{ov.asset_class.value} | {ds_list} |"
                )
        else:
            ov_groups: dict[tuple[str, str, str, tuple[str, ...]], list[str]] = {}
            for ov in overlaps:
                srcs = tuple(sorted({d.split(":", 1)[0] for d in ov.dataset_ids}))
                okey = (ov.model.value, ov.interval.value, ov.asset_class.value, srcs)
                ov_groups.setdefault(okey, []).append(ov.symbol)
            lines.extend(
                [
                    "| Model | Interval | Asset | Sources | Symbols | Sample |",
                    "|---|---|---|---|---:|---|",
                ]
            )
            for (mod, iv, ac, srcs), syms in sorted(ov_groups.items()):
                src_s = ", ".join(f"`{s}`" for s in srcs)
                samp = ", ".join(syms[:5]) + (", …" if len(syms) > 5 else "")
                lines.append(f"| {mod} | {iv} | {ac} | {src_s} | {len(syms):,} | {samp} |")
        lines.append("")

    return "\n".join(lines)


def write_data_map(db: CatalogDB, config: TesseraConfig) -> Path:
    """Atomically write DATA_MAP.md in the Tessera data home."""
    target = config.data_map_path
    content = render_data_map(db, config)
    tmp = target.parent / f".{target.name}.{uuid.uuid4().hex}.tmp"
    try:
        tmp.write_text(content, encoding="utf-8")
        os.replace(tmp, target)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise
    return target
