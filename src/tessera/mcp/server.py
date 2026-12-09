"""Thin, strictly read-only MCP server over ``tessera.api.Tessera`` (UML 01)."""

from __future__ import annotations

import argparse
import datetime as dt
import logging
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any, Literal

import pyarrow.parquet as pq
from mcp.server.mcpserver import MCPServer
from mcp.types import ToolAnnotations

from tessera import __version__
from tessera.api import Tessera
from tessera.config import probe_path_accessible
from tessera.errors import DatasetNotFoundError, ValidationError
from tessera.models import DataModel, PriceBasis

__all__ = ["TesseraMcpTools", "create_mcp_server", "main"]

_READ_ONLY_ANNOTATIONS = ToolAnnotations(
    readOnlyHint=True,
    destructiveHint=False,
    idempotentHint=True,
    openWorldHint=False,
)

_MAX_FIND_LIMIT = 200
_MAX_READ_LIMIT = 2000
_MAX_PARQUET_LIMIT = 1000
_MAX_CHANGES_LIMIT = 500
_MAX_OVERLAPS_LIMIT = 200

_SERVER_INSTRUCTIONS = (
    "Tessera is a local, provenance-backed market-data catalog and storage layer. "
    "Start with tessera_data_map or tessera_find to locate exact dataset_ids before reading. "
    "Use tessera_read for daily bars, series observations, corporate actions, fundamentals, "
    "and ticker listings. Use tessera_query_parquet for bounded slices of high-volume "
    "option_chains and intraday_bars Parquet archives. All tools are strictly read-only."
)


def _clamp(value: int, *, minimum: int = 1, maximum: int) -> int:
    return max(minimum, min(int(value), maximum))


def _parse_iso_date(value: str | None) -> dt.date | None:
    if value is None or value.strip() == "":
        return None
    try:
        return dt.date.fromisoformat(value.strip()[:10])
    except ValueError as exc:
        raise ValidationError(f"Expected ISO date YYYY-MM-DD, got {value!r}") from exc


def _json_safe(value: Any) -> Any:
    if isinstance(value, (dt.date, dt.datetime)):
        return value.isoformat()
    if isinstance(value, dict):
        return {str(k): _json_safe(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_json_safe(v) for v in value]
    return value


class TesseraMcpTools:
    """Stateless, strictly read-only tool handlers backed by short-lived ``Tessera.open()``."""

    def __init__(self, home: Path | str | None = None) -> None:
        self._home = Path(home).expanduser().resolve() if home is not None else None

    def _open(self) -> Tessera:
        return Tessera.open(self._home)

    def data_map(self) -> str:
        """Return the compact DATA_MAP.md catalog summary."""
        with self._open() as app:
            dm = app.config.data_map_path
            if dm.is_file():
                return dm.read_text(encoding="utf-8")
            from tessera.catalog.datamap import render_data_map

            return render_data_map(app.db, app.config)

    def where(self) -> dict[str, Any]:
        """Return Tessera data-home paths, dataset counts, and registered external roots."""
        with self._open() as app:
            return _json_safe(app.where())  # type: ignore[no-any-return]

    def doctor(self) -> dict[str, Any]:
        """Run read-only health checks (archive mount, SQLite WAL, boolean key presence)."""
        with self._open() as app:
            return _json_safe(app.doctor())  # type: ignore[no-any-return]

    def find(
        self,
        query: str = "",
        *,
        source: str | None = None,
        model: str | None = None,
        interval: str | None = None,
        asset_class: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        """Search datasets by symbol/keyword and optional typed filters."""
        eff_limit = _clamp(limit, maximum=_MAX_FIND_LIMIT)
        with self._open() as app:
            hits = app.find(
                query,
                source=source,
                model=model,
                interval=interval,
                asset_class=asset_class,
                limit=eff_limit,
            )
            return {
                "count": len(hits),
                "limit": eff_limit,
                "datasets": [
                    {
                        "dataset_id": h.dataset_id,
                        "source": h.source,
                        "symbol": h.symbol,
                        "asset_class": h.asset_class.value,
                        "model": h.model.value,
                        "interval": h.interval.value,
                        "basis": h.basis.value,
                        "calendar": h.calendar,
                        "storage_tier": h.storage_tier.value,
                        "first_date": h.first_date.isoformat() if h.first_date else None,
                        "last_date": h.last_date.isoformat() if h.last_date else None,
                        "row_count": h.row_count,
                    }
                    for h in hits
                ],
            }

    def describe(self, dataset_id: str) -> dict[str, Any]:
        """Return detailed metadata, partition summary, and audit count for one dataset."""
        with self._open() as app:
            ds = app.db.get_dataset(dataset_id)
            if ds is None:
                raise DatasetNotFoundError(f"Dataset not found: {dataset_id}")
            parts = app.db.get_partitions(dataset_id)
            changes = app.changes(dataset_id)
            return {
                "dataset_id": ds.dataset_id,
                "source": ds.source,
                "symbol": ds.symbol,
                "asset_class": ds.asset_class.value,
                "model": ds.model.value,
                "interval": ds.interval.value,
                "basis": ds.basis.value,
                "calendar": ds.calendar,
                "currency": ds.currency,
                "storage_tier": ds.storage_tier.value,
                "first_date": ds.first_date.isoformat() if ds.first_date else None,
                "last_date": ds.last_date.isoformat() if ds.last_date else None,
                "row_count": ds.row_count,
                "partition_count": len(parts),
                "partitions_sample": [
                    {
                        "tier": p.tier.value,
                        "partition_key": p.partition_key,
                        "min_date": p.min_date.isoformat() if p.min_date else None,
                        "max_date": p.max_date.isoformat() if p.max_date else None,
                        "row_count": p.row_count,
                        "status": p.status.value,
                    }
                    for p in parts[:25]
                ],
                "change_audit_count": len(changes),
            }

    def read(
        self,
        dataset_id: str,
        *,
        start: str | None = None,
        end: str | None = None,
        basis: str = "raw",
        require_coverage: bool = False,
        limit: int = 500,
        tail: bool = False,
    ) -> dict[str, Any]:
        """Unified read across Warm DB and Cold Parquet with bounded row output."""
        start_d = _parse_iso_date(start)
        end_d = _parse_iso_date(end)
        eff_limit = _clamp(limit, maximum=_MAX_READ_LIMIT)
        price_basis = PriceBasis(basis)

        with self._open() as app:
            ds = app.db.get_dataset(dataset_id)
            if ds is None:
                raise DatasetNotFoundError(f"Dataset not found: {dataset_id}")
            if ds.model in (DataModel.OPTION_CHAINS, DataModel.INTRADAY_BARS):
                raise ValidationError(
                    f"Dataset {dataset_id} uses high-volume model {ds.model.value!r}; "
                    "use tessera_query_parquet instead for bounded Parquet queries."
                )

            res = app.read(
                dataset_id,
                start=start_d,
                end=end_d,
                basis=price_basis,
                require_coverage=require_coverage,
            )
            total = res.table.num_rows
            if total > eff_limit:
                sliced = (
                    res.table.slice(total - eff_limit, eff_limit)
                    if tail
                    else res.table.slice(0, eff_limit)
                )
                truncated = True
            else:
                sliced = res.table
                truncated = False

            return {
                "dataset_id": res.dataset_id,
                "basis": res.basis.value,
                "tiers_read": [t.value for t in res.tiers_read],
                "total_rows": total,
                "returned_rows": sliced.num_rows,
                "truncated": truncated,
                "tail": tail,
                "applied_splits": [
                    {
                        "ex_date": s.ex_date.isoformat(),
                        "ratio": f"{s.ratio.num}/{s.ratio.den}",
                        "receipt_id": s.receipt_id,
                    }
                    for s in res.applied_splits
                ],
                "missing_sessions": [d.isoformat() for d in res.missing_sessions[:50]],
                "missing_sessions_count": len(res.missing_sessions),
                "rows": _json_safe(sliced.to_pylist()),
            }

    def query_parquet(
        self,
        dataset_id: str,
        *,
        start: str | None = None,
        end: str | None = None,
        columns: list[str] | None = None,
        limit: int = 200,
    ) -> dict[str, Any]:
        """Bounded DuckDB read over Cold/External Parquet partitions (options & intraday bars)."""
        start_d = _parse_iso_date(start)
        end_d = _parse_iso_date(end)
        eff_limit = _clamp(limit, maximum=_MAX_PARQUET_LIMIT)

        with self._open() as app:
            ds = app.db.get_dataset(dataset_id)
            if ds is None:
                raise DatasetNotFoundError(f"Dataset not found: {dataset_id}")
            parts = app.db.get_partitions(dataset_id)
            files: list[Path] = []
            for p in parts:
                if not p.file_path or "#" in p.file_path:
                    continue
                if start_d is not None and p.max_date is not None and p.max_date < start_d:
                    continue
                if end_d is not None and p.min_date is not None and p.min_date > end_d:
                    continue
                fp = Path(p.file_path)
                if not fp.is_absolute():
                    fp = app.config.archive_root / fp
                files.append(fp)

            if not files:
                return {
                    "dataset_id": dataset_id,
                    "partitions_matched": 0,
                    "returned_rows": 0,
                    "truncated": False,
                    "columns": [],
                    "rows": [],
                }

            probe_path_accessible(
                app.config.archive_root, timeout_s=app.config.mount_probe_timeout_s
            )
            available_cols = pq.read_schema(files[0]).names
            date_col: str | None = None
            for cand in ("date", "session", "ts", "timestamp"):
                if cand in available_cols:
                    date_col = cand
                    break

            start_bound: dt.date | dt.datetime | None = start_d
            end_bound: dt.date | dt.datetime | None = end_d
            if date_col in ("ts", "timestamp"):
                if start_d is not None:
                    start_bound = dt.datetime.combine(start_d, dt.time.min, tzinfo=dt.UTC)
                if end_d is not None:
                    end_bound = dt.datetime.combine(end_d, dt.time.max, tzinfo=dt.UTC)

            if columns is not None:
                unknown = [c for c in columns if c not in available_cols]
                if unknown:
                    raise ValidationError(
                        f"Unknown columns {unknown} for {dataset_id} (available: {available_cols})"
                    )

            rows: list[dict[str, Any]] = []
            truncated = False
            sym_filter = dataset_id if "dataset_id" in available_cols else None
            for batch in app.stream_files(
                files,
                columns=columns,
                date_col=date_col if (start_bound is not None or end_bound is not None) else None,
                start=start_bound,
                end=end_bound,
                symbol=sym_filter,
                symbol_col="dataset_id" if sym_filter is not None else None,
                batch_size=min(2048, eff_limit + 1),
            ):
                for row in batch.to_pylist():
                    if len(rows) >= eff_limit:
                        truncated = True
                        break
                    rows.append(_json_safe(row))
                if truncated:
                    break

            return {
                "dataset_id": dataset_id,
                "partitions_matched": len(files),
                "available_columns": available_cols,
                "returned_rows": len(rows),
                "truncated": truncated,
                "rows": rows,
            }

    def changes(self, dataset_id: str, *, limit: int = 100) -> dict[str, Any]:
        """Return audited provider corrections and corporate-action changes for a dataset."""
        eff_limit = _clamp(limit, maximum=_MAX_CHANGES_LIMIT)
        with self._open() as app:
            chgs = app.changes(dataset_id)
            sliced = chgs[-eff_limit:]
            return {
                "dataset_id": dataset_id,
                "total_changes": len(chgs),
                "returned": len(sliced),
                "changes": [
                    {
                        "record_key": c.record_key,
                        "change_type": c.change_type.value,
                        "field_name": c.field_name,
                        "old_value": c.old_value,
                        "new_value": c.new_value,
                        "old_receipt_id": c.old_receipt_id,
                        "new_receipt_id": c.new_receipt_id,
                        "reason": c.reason,
                        "recorded_at": c.recorded_at.isoformat(),
                    }
                    for c in sliced
                ],
            }

    def overlaps(self, *, limit: int = 100) -> dict[str, Any]:
        """List multi-source overlapping dataset groups."""
        eff_limit = _clamp(limit, maximum=_MAX_OVERLAPS_LIMIT)
        with self._open() as app:
            ovs = app.overlaps()
            sliced = ovs[:eff_limit]
            return {
                "total_overlaps": len(ovs),
                "returned": len(sliced),
                "overlaps": [
                    {
                        "symbol": o.symbol,
                        "model": o.model.value,
                        "interval": o.interval.value,
                        "asset_class": o.asset_class.value,
                        "dataset_ids": list(o.dataset_ids),
                    }
                    for o in sliced
                ],
            }


def create_mcp_server(home: Path | str | None = None) -> MCPServer:
    """Create a configured, read-only Tessera MCPServer instance."""
    tools = TesseraMcpTools(home=home)
    server = MCPServer(
        name="tessera",
        title="Tessera Market Data",
        version=__version__,
        instructions=_SERVER_INSTRUCTIONS,
        log_level="WARNING",
    )

    @server.resource(
        "tessera://data-map",
        name="data_map",
        title="Tessera Data Map",
        description="Compact Markdown overview of all datasets, coverage, and overlaps.",
        mime_type="text/markdown",
    )
    def data_map_resource() -> str:
        return tools.data_map()

    @server.tool(
        name="tessera_data_map",
        description=(
            "Return the compact DATA_MAP.md summary of all datasets, coverage ranges, "
            "row counts, and overlaps. Call this first in a fresh session."
        ),
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    def tessera_data_map() -> str:
        return tools.data_map()

    @server.tool(
        name="tessera_where",
        description="Return Tessera home paths, archive root, and total dataset count.",
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    def tessera_where() -> dict[str, Any]:
        return tools.where()

    @server.tool(
        name="tessera_doctor",
        description=(
            "Check Tessera health: archive mount accessibility, SQLite WAL integrity, "
            "quarantine counts, and boolean API key presence (never prints secrets)."
        ),
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    def tessera_doctor() -> dict[str, Any]:
        return tools.doctor()

    @server.tool(
        name="tessera_find",
        description=(
            "Search the Tessera catalog by symbol or keyword with optional filters "
            "(source, model, interval, asset_class). Returns exact dataset_ids in milliseconds."
        ),
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    def tessera_find(
        query: str = "",
        source: str | None = None,
        model: str | None = None,
        interval: str | None = None,
        asset_class: str | None = None,
        limit: int = 50,
    ) -> dict[str, Any]:
        return tools.find(
            query=query,
            source=source,
            model=model,
            interval=interval,
            asset_class=asset_class,
            limit=limit,
        )

    @server.tool(
        name="tessera_describe",
        description="Return full metadata, partition summary, and audit count for one dataset_id.",
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    def tessera_describe(dataset_id: str) -> dict[str, Any]:
        return tools.describe(dataset_id)

    @server.tool(
        name="tessera_read",
        description=(
            "Read daily_bars, series_observations, corporate_actions, fundamentals, or listings "
            "across Warm DB and Cold Parquet with optional date range (YYYY-MM-DD), basis "
            "('raw' or 'split_only'), coverage check, and bounded limit (<=2000; tail=True "
            "returns latest rows)."
        ),
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    def tessera_read(
        dataset_id: str,
        start: str | None = None,
        end: str | None = None,
        basis: str = "raw",
        require_coverage: bool = False,
        limit: int = 500,
        tail: bool = False,
    ) -> dict[str, Any]:
        return tools.read(
            dataset_id,
            start=start,
            end=end,
            basis=basis,
            require_coverage=require_coverage,
            limit=limit,
            tail=tail,
        )

    @server.tool(
        name="tessera_query_parquet",
        description=(
            "Query a bounded slice of high-volume Cold Parquet datasets (option_chains or "
            "intraday_bars) with date-partition pruning, optional column projection, and "
            "limit <= 1000."
        ),
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    def tessera_query_parquet(
        dataset_id: str,
        start: str | None = None,
        end: str | None = None,
        columns: list[str] | None = None,
        limit: int = 200,
    ) -> dict[str, Any]:
        return tools.query_parquet(dataset_id, start=start, end=end, columns=columns, limit=limit)

    @server.tool(
        name="tessera_changes",
        description="Return audited provider corrections and change history for a dataset_id.",
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    def tessera_changes(dataset_id: str, limit: int = 100) -> dict[str, Any]:
        return tools.changes(dataset_id, limit=limit)

    @server.tool(
        name="tessera_overlaps",
        description=(
            "List overlapping multi-source datasets sharing (symbol, model, interval, asset)."
        ),
        annotations=_READ_ONLY_ANNOTATIONS,
    )
    def tessera_overlaps(limit: int = 100) -> dict[str, Any]:
        return tools.overlaps(limit=limit)

    return server


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point for ``tessera-mcp`` (stdout reserved strictly for JSON-RPC)."""
    logging.basicConfig(
        stream=sys.stderr,
        level=logging.WARNING,
        format="%(levelname)s %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(
        prog="tessera-mcp",
        description="Read-only MCP server for Tessera market-data catalog",
    )
    parser.add_argument("--home", default=None, help="Tessera data-home directory")
    parser.add_argument(
        "--transport",
        default="stdio",
        choices=["stdio", "streamable-http"],
        help="MCP transport (default: stdio)",
    )
    args = parser.parse_args(argv)
    transport: Literal["stdio", "streamable-http"] = args.transport
    server = create_mcp_server(home=args.home)
    server.run(transport=transport)
    return 0
