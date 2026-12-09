"""Thin CLI wrapper over Tessera Python API (UML 01)."""

from __future__ import annotations

import argparse
import datetime as dt
import json
import sys
from collections.abc import Sequence
from typing import Any

from tessera import __version__
from tessera.api import Tessera
from tessera.errors import TesseraError
from tessera.models import AssetClass, DataModel, Interval, PriceBasis

__all__ = ["main"]


def _pos_int(value: str) -> int:
    try:
        parsed = int(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected integer, got {value!r}") from exc
    if parsed < 1:
        raise argparse.ArgumentTypeError(f"Expected positive integer >= 1, got {parsed}")
    return parsed


def _parse_date(value: str) -> dt.date:
    try:
        return dt.date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(f"Expected YYYY-MM-DD date, got {value!r}") from exc


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="tessera", description="Tessera v0.6 market-data layer")
    parser.add_argument("--version", action="version", version=f"tessera {__version__}")
    parser.add_argument("--home", default=None, help="Tessera data-home directory")
    sub = parser.add_subparsers(dest="cmd", required=True)

    p_init = sub.add_parser("init", help="Initialize a Tessera data home")
    p_init.add_argument("--archive-root", default=None, help="Parquet archive directory")
    p_init.add_argument("--archive-after-days", type=_pos_int, default=90)

    p_where = sub.add_parser("where", help="Show data-home paths and counts")
    p_where.add_argument("--json", action="store_true", dest="as_json")

    p_doc = sub.add_parser("doctor", help="Check home, archive mount, SQLite integrity, and keys")
    p_doc.add_argument("--json", action="store_true", dest="as_json")

    p_dm = sub.add_parser("data-map", help="Regenerate DATA_MAP.md")
    p_dm.add_argument("--json", action="store_true", dest="as_json")

    p_find = sub.add_parser("find", help="Search datasets in the catalog")
    p_find.add_argument("query", nargs="?", default="")
    p_find.add_argument("--source", default=None)
    p_find.add_argument("--model", default=None)
    p_find.add_argument("--interval", default=None)
    p_find.add_argument("--asset-class", default=None)
    p_find.add_argument("--limit", type=_pos_int, default=100)
    p_find.add_argument("--json", action="store_true", dest="as_json")

    p_read = sub.add_parser("read", help="Read a dataset across warm DB and cold Parquet")
    p_read.add_argument("dataset_id")
    p_read.add_argument("--start", type=_parse_date, default=None)
    p_read.add_argument("--end", type=_parse_date, default=None)
    p_read.add_argument("--basis", default="raw", choices=[b.value for b in PriceBasis])
    p_read.add_argument("--require-coverage", action="store_true")
    p_read.add_argument("--json", action="store_true", dest="as_json")

    p_chg = sub.add_parser("changes", help="Show audited changes for a dataset")
    p_chg.add_argument("dataset_id")
    p_chg.add_argument("--json", action="store_true", dest="as_json")

    p_run = sub.add_parser("run", help="Run active subscriptions")
    p_run.add_argument("--source", default=None)
    p_run.add_argument("--archive", action="store_true")
    p_run.add_argument("--json", action="store_true", dest="as_json")

    p_arch = sub.add_parser("archive", help="Archive eligible warm DB partitions to Parquet")
    p_arch.add_argument("--after-days", type=_pos_int, default=90)
    p_arch.add_argument("--limit", type=_pos_int, default=32)
    p_arch.add_argument("--json", action="store_true", dest="as_json")

    p_subs = sub.add_parser("subs", help="Manage subscriptions.toml")
    subs_sub = p_subs.add_subparsers(dest="subs_cmd", required=True)
    subs_sub.add_parser("list").add_argument("--json", action="store_true", dest="as_json")
    p_sadd = subs_sub.add_parser("add")
    p_sadd.add_argument("source")
    p_sadd.add_argument("symbol")
    p_sadd.add_argument("--model", default="daily_bars")
    p_sadd.add_argument("--interval", default="1d")
    p_sadd.add_argument("--asset-class", default="equity")
    p_sadd.add_argument("--calendar", default=None)
    p_sadd.add_argument("--history-start", type=_parse_date, default=None)
    p_sadd.add_argument("--pin-warm", action="store_true")
    for act in ("pause", "resume", "remove"):
        pa_cmd = subs_sub.add_parser(act)
        pa_cmd.add_argument("source")
        pa_cmd.add_argument("symbol")
        pa_cmd.add_argument("--model", default="daily_bars")
        pa_cmd.add_argument("--interval", default="1d")

    p_reg = sub.add_parser("register-legacy", help="Register a legacy Parquet dir or SQLite DB")
    p_reg.add_argument("path")
    p_reg.add_argument("--kind", default="parquet_dir", choices=["parquet_dir", "sqlite_db"])
    p_reg.add_argument("--source", default=None)
    p_reg.add_argument("--model", default="daily_bars")
    p_reg.add_argument("--interval", default="1d")
    p_reg.add_argument("--asset-class", default="equity")
    p_reg.add_argument("--symbol-col", default=None)
    p_reg.add_argument("--date-col", default=None)
    p_reg.add_argument("--json", action="store_true", dest="as_json")

    p_ov = sub.add_parser("overlaps", help="Show overlapping/duplicate dataset groups")
    p_ov.add_argument("--json", action="store_true", dest="as_json")

    p_cons = sub.add_parser(
        "consolidate", help="Deduplicate overlapping datasets into canonical Parquet"
    )
    p_cons.add_argument(
        "--datasets", nargs="+", required=True, help="Dataset IDs in priority order"
    )
    p_cons.add_argument("--target-source", required=True)
    p_cons.add_argument("--key", nargs="+", required=True, help="Natural key columns")
    p_cons.add_argument(
        "--value-cols", nargs="*", default=[], help="Value columns for conflict check"
    )
    p_cons.add_argument("--date-col", required=True)
    p_cons.add_argument(
        "--apply", action="store_true", help="Write canonical Parquet (default: dry-run)"
    )
    p_cons.add_argument("--json", action="store_true", dest="as_json")

    p_ret = sub.add_parser("retire", help="Process a consolidation retirement manifest")
    p_ret.add_argument("manifest")
    p_ret.add_argument("--confirm-delete", action="store_true")
    p_ret.add_argument("--json", action="store_true", dest="as_json")

    p_mcp = sub.add_parser("mcp", help="Run the read-only MCP server (default: stdio)")
    p_mcp.add_argument(
        "--transport",
        default="stdio",
        choices=["stdio", "streamable-http"],
        help="MCP transport protocol",
    )

    return parser


def _emit(payload: Any, *, as_json: bool) -> None:
    if as_json:
        print(json.dumps(payload, indent=2, default=str))
    else:
        if isinstance(payload, list):
            for item in payload:
                print(item)
        elif isinstance(payload, dict):
            for k, v in payload.items():
                print(f"{k}: {v}")
        else:
            print(payload)


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entry point returning POSIX exit code."""
    parser = _build_parser()
    try:
        args = parser.parse_args(argv)
    except SystemExit as exc:
        return int(exc.code) if isinstance(exc.code, int) else 2

    try:
        if args.cmd == "init":
            with Tessera.init(
                args.home,
                archive_root=args.archive_root,
                archive_after_days=args.archive_after_days,
            ) as app:
                print(f"Initialized Tessera v0.6 home at {app.config.data_home}")
            return 0

        if args.cmd == "mcp":
            from tessera.mcp.server import main as mcp_main

            mcp_argv = ["--transport", str(args.transport)]
            if args.home is not None:
                mcp_argv = ["--home", str(args.home), *mcp_argv]
            return mcp_main(mcp_argv)

        with Tessera.open(args.home) as app:
            if args.cmd == "where":
                _emit(app.where(), as_json=args.as_json)
            elif args.cmd == "doctor":
                _emit(app.doctor(), as_json=args.as_json)
            elif args.cmd == "data-map":
                path = app.write_data_map()
                _emit({"data_map_path": str(path)}, as_json=args.as_json)
            elif args.cmd == "find":
                hits = app.find(
                    args.query,
                    source=args.source,
                    model=args.model,
                    interval=args.interval,
                    asset_class=args.asset_class,
                    limit=args.limit,
                )
                out = [
                    {
                        "dataset_id": h.dataset_id,
                        "symbol": h.symbol,
                        "asset_class": h.asset_class.value,
                        "model": h.model.value,
                        "interval": h.interval.value,
                        "storage_tier": h.storage_tier.value,
                        "first_date": h.first_date.isoformat() if h.first_date else None,
                        "last_date": h.last_date.isoformat() if h.last_date else None,
                        "row_count": h.row_count,
                    }
                    for h in hits
                ]
                _emit(out, as_json=args.as_json)
            elif args.cmd == "read":
                res = app.read(
                    args.dataset_id,
                    start=args.start,
                    end=args.end,
                    basis=PriceBasis(args.basis),
                    require_coverage=args.require_coverage,
                )
                payload = {
                    "dataset_id": res.dataset_id,
                    "basis": res.basis.value,
                    "row_count": res.table.num_rows,
                    "tiers_read": [t.value for t in res.tiers_read],
                    "missing_sessions": [d.isoformat() for d in res.missing_sessions],
                    "rows": res.table.to_pylist(),
                }
                _emit(payload, as_json=args.as_json)
            elif args.cmd == "changes":
                chgs = [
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
                    for c in app.changes(args.dataset_id)
                ]
                _emit(chgs, as_json=args.as_json)
            elif args.cmd == "run":
                s = app.run(source_filter=args.source, archive=args.archive)
                _emit(
                    {
                        "fetched": s.fetched,
                        "skipped_already_fetched": s.skipped_already_fetched,
                        "rows_written": s.rows_written,
                        "corrections": s.corrections,
                        "quarantined": s.quarantined,
                        "empty": s.empty,
                        "deferred": s.deferred,
                        "errors": s.errors,
                    },
                    as_json=args.as_json,
                )
            elif args.cmd == "archive":
                rep = app.archive_cold(after_days=args.after_days, limit=args.limit)
                _emit(
                    {"moved": rep.moved, "skipped": rep.skipped, "errors": rep.errors},
                    as_json=args.as_json,
                )
            elif args.cmd == "subs":
                if args.subs_cmd == "list":
                    _emit(
                        [
                            {
                                "source": s.source,
                                "symbol": s.symbol,
                                "model": s.model.value,
                                "interval": s.interval.value,
                                "status": s.status.value,
                            }
                            for s in app.subs_list()
                        ],
                        as_json=args.as_json,
                    )
                elif args.subs_cmd == "add":
                    app.subs_add(
                        source=args.source,
                        symbol=args.symbol,
                        model=DataModel(args.model),
                        interval=Interval(args.interval),
                        asset_class=AssetClass(args.asset_class),
                        calendar=args.calendar,
                        history_start=args.history_start,
                        pin_warm=args.pin_warm,
                    )
                    print(f"Subscribed {args.source}:{args.symbol} ({args.model})")
                else:
                    fn = {
                        "pause": app.subs_pause,
                        "resume": app.subs_resume,
                        "remove": app.subs_remove,
                    }[args.subs_cmd]
                    ok = fn(
                        args.source,
                        args.symbol,
                        DataModel(args.model),
                        interval=Interval(args.interval),
                    )
                    if not ok:
                        print(
                            f"Subscription not found: {args.source}:{args.symbol}", file=sys.stderr
                        )
                        return 1
            elif args.cmd == "register-legacy":
                scan_rep = app.register_legacy(
                    args.path,
                    kind=args.kind,
                    source=args.source,
                    model=DataModel(args.model),
                    interval=Interval(args.interval),
                    asset_class=AssetClass(args.asset_class),
                    symbol_col=args.symbol_col,
                    date_col=args.date_col,
                )
                _emit(
                    {
                        "root_id": scan_rep.root_id,
                        "status": scan_rep.status,
                        "files_scanned": scan_rep.files_scanned,
                        "datasets_found": scan_rep.datasets_found,
                        "error": scan_rep.error,
                    },
                    as_json=args.as_json,
                )
            elif args.cmd == "overlaps":
                ovs = [
                    {
                        "symbol": o.symbol,
                        "model": o.model.value,
                        "interval": o.interval.value,
                        "asset_class": o.asset_class.value,
                        "dataset_ids": list(o.dataset_ids),
                    }
                    for o in app.overlaps()
                ]
                _emit(ovs, as_json=args.as_json)
            elif args.cmd == "consolidate":
                crep = app.consolidate(
                    dataset_ids=args.datasets,
                    target_source=args.target_source,
                    natural_key=args.key,
                    value_cols=args.value_cols,
                    date_col=args.date_col,
                    dry_run=not args.apply,
                )
                _emit(
                    {
                        "run_id": crep.run_id,
                        "dry_run": crep.dry_run,
                        "target_dataset_id": crep.target_dataset_id,
                        "input_rows": crep.input_rows,
                        "unique_rows": crep.unique_rows,
                        "exact_duplicates": crep.exact_duplicates,
                        "conflict_count": crep.conflict_count,
                        "verified": crep.verified,
                        "retirement_manifest_path": crep.retirement_manifest_path,
                    },
                    as_json=args.as_json,
                )
            elif args.cmd == "retire":
                rrep = app.retire_legacy(args.manifest, confirm_delete=args.confirm_delete)
                _emit(
                    {
                        "manifest_path": rrep.manifest_path,
                        "confirm_delete": rrep.confirm_delete,
                        "eligible_files": rrep.eligible_files,
                        "deleted": rrep.deleted,
                        "already_missing": rrep.already_missing,
                    },
                    as_json=args.as_json,
                )
        return 0
    except TesseraError as exc:
        print(f"Error: {exc}", file=sys.stderr)
        return 1
