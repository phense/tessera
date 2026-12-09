"""In-memory DuckDB Parquet query engine and unified Warm DB + Cold Parquet reader (Seq 2)."""

from __future__ import annotations

import datetime as dt
import hashlib
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from tessera.calendars import CalendarRegistry
from tessera.config import TesseraConfig, probe_path_accessible
from tessera.errors import DatasetNotFoundError, IncompleteCoverageError
from tessera.models import (
    CORPORATE_ACTIONS_SCHEMA,
    DAILY_BARS_SCHEMA,
    FUNDAMENTALS_SCHEMA,
    LISTINGS_SCHEMA,
    SERIES_OBSERVATIONS_SCHEMA,
    AppliedSplit,
    DataModel,
    PriceBasis,
    ReadResult,
    StorageTier,
    apply_split_adjustments,
)
from tessera.storage.db import CatalogDB

__all__ = [
    "ParquetFingerprint",
    "parquet_fingerprint",
    "query_parquet",
    "read_dataset",
    "stream_parquet",
]


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _build_parquet_sql(
    files: Sequence[Path],
    *,
    columns: Sequence[str] | None = None,
    date_col: str | None = None,
    start: dt.date | dt.datetime | None = None,
    end: dt.date | dt.datetime | None = None,
    symbol: str | None = None,
    symbol_col: str | None = None,
    order_by: str | None = None,
) -> tuple[str, list[Any]]:
    col_sql = ", ".join(_quote_ident(c) for c in columns) if columns else "*"
    file_list = [str(Path(f)) for f in files]
    clauses: list[str] = []
    params: list[Any] = [file_list]
    if symbol is not None and symbol_col is not None:
        clauses.append(f"{_quote_ident(symbol_col)} = ?")
        params.append(symbol)
    if start is not None and date_col is not None:
        clauses.append(f"{_quote_ident(date_col)} >= ?")
        params.append(start)
    if end is not None and date_col is not None:
        clauses.append(f"{_quote_ident(date_col)} <= ?")
        params.append(end)
    where_sql = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    order_sql = f" ORDER BY {_quote_ident(order_by)}" if order_by else ""
    sql = f"SELECT {col_sql} FROM read_parquet(?, hive_partitioning = false){where_sql}{order_sql}"
    return sql, params


def _duckdb_utc() -> duckdb.DuckDBPyConnection:
    con = duckdb.connect(":memory:")
    con.execute("SET TimeZone = 'UTC'")
    return con


def query_parquet(
    files: Sequence[Path],
    *,
    columns: Sequence[str] | None = None,
    date_col: str | None = None,
    start: dt.date | dt.datetime | None = None,
    end: dt.date | dt.datetime | None = None,
    symbol: str | None = None,
    symbol_col: str | None = None,
    order_by: str | None = None,
) -> pa.Table:
    """Query one or more Parquet files via an isolated in-memory DuckDB connection (EC-07)."""
    if not files:
        return pa.table({})
    sql, params = _build_parquet_sql(
        files,
        columns=columns,
        date_col=date_col,
        start=start,
        end=end,
        symbol=symbol,
        symbol_col=symbol_col,
        order_by=order_by,
    )
    con = _duckdb_utc()
    try:
        return con.sql(sql, params=params).to_arrow_table()
    finally:
        con.close()


def stream_parquet(
    files: Sequence[Path],
    *,
    columns: Sequence[str] | None = None,
    date_col: str | None = None,
    start: dt.date | dt.datetime | None = None,
    end: dt.date | dt.datetime | None = None,
    symbol: str | None = None,
    symbol_col: str | None = None,
    order_by: str | None = None,
    batch_size: int = 8192,
) -> Iterator[pa.RecordBatch]:
    """Stream filtered Arrow RecordBatches from Parquet in bounded RAM (EC-10)."""
    if not files:
        return
    sql, params = _build_parquet_sql(
        files,
        columns=columns,
        date_col=date_col,
        start=start,
        end=end,
        symbol=symbol,
        symbol_col=symbol_col,
        order_by=order_by,
    )
    con = _duckdb_utc()
    try:
        reader = con.sql(sql, params=params).to_arrow_reader(batch_size)
        if reader is not None:
            for batch in reader:
                if batch.num_rows > 0:
                    yield batch
    finally:
        con.close()


@dataclass(frozen=True, slots=True)
class ParquetFingerprint:
    """Deterministic content fingerprint used to verify tiering readback (EC-12)."""

    row_count: int
    min_date: dt.date | None
    max_date: dt.date | None
    content_sha256: str


def _canon_val(v: Any) -> str:
    if isinstance(v, dt.datetime):
        return (v.replace(tzinfo=dt.UTC) if v.tzinfo is None else v.astimezone(dt.UTC)).isoformat()
    if isinstance(v, dt.date):
        return v.isoformat()
    return repr(v)


def table_fingerprint(table: pa.Table, *, date_col: str = "session") -> ParquetFingerprint:
    """Compute row count, date bounds, and deterministic row-value SHA-256 over a table."""
    if table.num_rows == 0:
        return ParquetFingerprint(0, None, None, hashlib.sha256(b"").hexdigest())
    rows = table.to_pylist()
    rows.sort(key=lambda r: r[date_col])
    digest = hashlib.sha256()
    for r in rows:
        parts = [f"{k}={_canon_val(r[k])}" for k in sorted(r.keys())]
        digest.update(("|".join(parts) + "\n").encode("utf-8"))
    dates = [r[date_col] for r in rows]
    return ParquetFingerprint(
        row_count=len(rows),
        min_date=min(dates),
        max_date=max(dates),
        content_sha256=digest.hexdigest(),
    )


def parquet_fingerprint(path: Path, *, date_col: str = "session") -> ParquetFingerprint:
    """Read a Parquet file back through in-memory DuckDB and compute its fingerprint."""
    tbl = query_parquet([path], order_by=date_col)
    return table_fingerprint(tbl, date_col=date_col)


def _warm_daily_bars_table(
    db: CatalogDB, dataset_id: str, start: dt.date | None, end: dt.date | None
) -> pa.Table:
    clauses = ["dataset_id = ?"]
    params: list[Any] = [dataset_id]
    if start is not None:
        clauses.append("session >= ?")
        params.append(start.isoformat())
    if end is not None:
        clauses.append("session <= ?")
        params.append(end.isoformat())
    with db.read() as conn:
        rows = conn.execute(
            f"SELECT * FROM daily_bars_warm WHERE {' AND '.join(clauses)} ORDER BY session",
            params,
        ).fetchall()
    if not rows:
        return DAILY_BARS_SCHEMA.empty_table()
    return pa.table(
        {
            "session": [dt.date.fromisoformat(r["session"]) for r in rows],
            "open": [float(r["open"]) for r in rows],
            "high": [float(r["high"]) for r in rows],
            "low": [float(r["low"]) for r in rows],
            "close": [float(r["close"]) for r in rows],
            "volume": [float(r["volume"]) for r in rows],
            "adjusted_close": [
                None if r["adjusted_close"] is None else float(r["adjusted_close"]) for r in rows
            ],
            "volume_split_adjusted": [bool(r["volume_split_adjusted"]) for r in rows],
            "receipt_id": [str(r["receipt_id"]) for r in rows],
            "captured_at": [dt.datetime.fromisoformat(r["captured_at"]) for r in rows],
        },
        schema=DAILY_BARS_SCHEMA,
    )


def _warm_series_table(
    db: CatalogDB, dataset_id: str, start: dt.date | None, end: dt.date | None
) -> pa.Table:
    clauses = ["dataset_id = ?"]
    params: list[Any] = [dataset_id]
    if start is not None:
        clauses.append("obs_date >= ?")
        params.append(start.isoformat())
    if end is not None:
        clauses.append("obs_date <= ?")
        params.append(end.isoformat())
    with db.read() as conn:
        rows = conn.execute(
            "SELECT * FROM series_observations_warm "
            f"WHERE {' AND '.join(clauses)} ORDER BY obs_date",
            params,
        ).fetchall()
    if not rows:
        return SERIES_OBSERVATIONS_SCHEMA.empty_table()
    return pa.table(
        {
            "obs_date": [dt.date.fromisoformat(r["obs_date"]) for r in rows],
            "value": [str(r["value"]) for r in rows],
            "unit": [r["unit"] for r in rows],
            "release_date": [
                dt.date.fromisoformat(r["release_date"]) if r["release_date"] else None
                for r in rows
            ],
            "receipt_id": [str(r["receipt_id"]) for r in rows],
            "captured_at": [dt.datetime.fromisoformat(r["captured_at"]) for r in rows],
        },
        schema=SERIES_OBSERVATIONS_SCHEMA,
    )


def _warm_corporate_actions_table(
    db: CatalogDB, dataset_id: str, start: dt.date | None, end: dt.date | None
) -> pa.Table:
    rows = db.read_corporate_actions_warm(dataset_id, start=start, end=end)
    if not rows:
        return CORPORATE_ACTIONS_SCHEMA.empty_table()
    return pa.table(
        {
            "event_key": [str(r["event_key"]) for r in rows],
            "action_type": [str(r["action_type"]) for r in rows],
            "ex_date": [dt.date.fromisoformat(r["ex_date"]) for r in rows],
            "ratio_num": [
                int(r["ratio_num"]) if r["ratio_num"] is not None else None for r in rows
            ],
            "ratio_den": [
                int(r["ratio_den"]) if r["ratio_den"] is not None else None for r in rows
            ],
            "cash_amount": [
                str(r["cash_amount"]) if r["cash_amount"] is not None else None for r in rows
            ],
            "currency": [str(r["currency"]) if r["currency"] is not None else None for r in rows],
            "declaration_date": [
                dt.date.fromisoformat(r["declaration_date"]) if r["declaration_date"] else None
                for r in rows
            ],
            "pay_date": [
                dt.date.fromisoformat(r["pay_date"]) if r["pay_date"] else None for r in rows
            ],
            "receipt_id": [str(r["receipt_id"]) for r in rows],
            "captured_at": [dt.datetime.fromisoformat(r["captured_at"]) for r in rows],
        },
        schema=CORPORATE_ACTIONS_SCHEMA,
    )


def _warm_fundamentals_table(
    db: CatalogDB, dataset_id: str, start: dt.date | None, end: dt.date | None
) -> pa.Table:
    rows = db.read_fundamentals_warm(dataset_id, start=start, end=end)
    if not rows:
        return FUNDAMENTALS_SCHEMA.empty_table()
    return pa.table(
        {
            "period_end": [dt.date.fromisoformat(r["period_end"]) for r in rows],
            "filed_date": [
                dt.date.fromisoformat(r["filed_date"]) if r["filed_date"] else None for r in rows
            ],
            "form": [str(r["form"]) for r in rows],
            "metric": [str(r["metric"]) for r in rows],
            "value": [str(r["value"]) for r in rows],
            "unit": [str(r["unit"]) for r in rows],
            "receipt_id": [str(r["receipt_id"]) for r in rows],
        },
        schema=FUNDAMENTALS_SCHEMA,
    )


def _warm_listings_table(
    db: CatalogDB, dataset_id: str, start: dt.date | None, end: dt.date | None
) -> pa.Table:
    rows = db.read_listings_warm(dataset_id, start=start, end=end)
    if not rows:
        return LISTINGS_SCHEMA.empty_table()
    return pa.table(
        {
            "symbol": [str(r["symbol"]) for r in rows],
            "exchange": [str(r["exchange"]) for r in rows],
            "asset_type": [str(r["asset_type"]) for r in rows],
            "currency": [str(r["currency"]) for r in rows],
            "start_date": [
                dt.date.fromisoformat(r["start_date"]) if r["start_date"] else None for r in rows
            ],
            "end_date": [
                dt.date.fromisoformat(r["end_date"]) if r["end_date"] else None for r in rows
            ],
            "receipt_id": [str(r["receipt_id"]) for r in rows],
        },
        schema=LISTINGS_SCHEMA,
    )


def read_dataset(
    db: CatalogDB,
    config: TesseraConfig,
    dataset_id: str,
    *,
    start: dt.date | None = None,
    end: dt.date | None = None,
    basis: PriceBasis = PriceBasis.RAW,
    require_coverage: bool = False,
    reference_date: dt.date | None = None,
) -> ReadResult:
    """Unified read across Warm DB and Cold Parquet with split adjustment & coverage check."""
    ds = db.get_dataset(dataset_id)
    if ds is None:
        raise DatasetNotFoundError(f"Dataset not found: {dataset_id}")

    if ds.model in (DataModel.CORPORATE_ACTIONS, DataModel.FUNDAMENTALS, DataModel.LISTINGS):
        if ds.model == DataModel.CORPORATE_ACTIONS:
            table = _warm_corporate_actions_table(db, dataset_id, start, end)
        elif ds.model == DataModel.FUNDAMENTALS:
            table = _warm_fundamentals_table(db, dataset_id, start, end)
        else:
            table = _warm_listings_table(db, dataset_id, start, end)
        db.touch_dataset_accessed(dataset_id)
        return ReadResult(
            dataset_id=dataset_id,
            basis=PriceBasis.NONE,
            table=table,
            tiers_read=(StorageTier.WARM_DB,) if table.num_rows > 0 else (),
            applied_splits=(),
            missing_sessions=(),
        )

    date_col = "session" if ds.model == DataModel.DAILY_BARS else "obs_date"
    schema = DAILY_BARS_SCHEMA if ds.model == DataModel.DAILY_BARS else SERIES_OBSERVATIONS_SCHEMA

    tiers_read: list[StorageTier] = []
    merged_by_date: dict[dt.date, dict[str, Any]] = {}

    # 1. Cold Parquet partitions overlapping [start, end]
    cold_parts = db.get_partitions(dataset_id, tier=StorageTier.COLD_PARQUET)
    selected_files: list[Path] = []
    for part in cold_parts:
        if part.file_path is None:
            continue
        if start is not None and part.max_date is not None and part.max_date < start:
            continue
        if end is not None and part.min_date is not None and part.min_date > end:
            continue
        fpath = Path(part.file_path)
        if not fpath.is_absolute():
            fpath = config.archive_root / fpath
        selected_files.append(fpath)

    if selected_files:
        probe_path_accessible(config.archive_root, timeout_s=config.mount_probe_timeout_s)
        shared_files: list[Path] = []
        single_files: list[Path] = []
        for fpath in selected_files:
            if "dataset_id" in pq.read_schema(fpath).names:
                shared_files.append(fpath)
            else:
                single_files.append(fpath)
        for batch_files, sym_filter in (
            (shared_files, dataset_id),
            (single_files, None),
        ):
            if not batch_files:
                continue
            cold_tbl = query_parquet(
                batch_files,
                date_col=date_col,
                start=start,
                end=end,
                symbol=sym_filter,
                symbol_col="dataset_id" if sym_filter is not None else None,
                order_by=date_col,
            )
            if cold_tbl.num_rows > 0:
                if StorageTier.COLD_PARQUET not in tiers_read:
                    tiers_read.append(StorageTier.COLD_PARQUET)
                for row in cold_tbl.to_pylist():
                    merged_by_date[row[date_col]] = row

    # 2. Warm DB rows (warm wins on any overlap)
    if ds.model == DataModel.DAILY_BARS:
        warm_tbl = _warm_daily_bars_table(db, dataset_id, start, end)
    else:
        warm_tbl = _warm_series_table(db, dataset_id, start, end)

    if warm_tbl.num_rows > 0:
        tiers_read.append(StorageTier.WARM_DB)
        for row in warm_tbl.to_pylist():
            merged_by_date[row[date_col]] = row

    ordered = [merged_by_date[k] for k in sorted(merged_by_date)]
    if ordered:
        cols = {name: [r[name] for r in ordered] for name in schema.names}
        table = pa.table(cols, schema=schema)
    else:
        table = schema.empty_table()

    db.touch_dataset_accessed(dataset_id)

    # 3. Split adjustment if requested
    applied_splits: tuple[AppliedSplit, ...] = ()
    if ds.model == DataModel.DAILY_BARS and basis == PriceBasis.SPLIT_ONLY and table.num_rows > 0:
        actions = db.get_corporate_actions(ds.source, ds.symbol, asset_class=ds.asset_class)
        table, applied_splits = apply_split_adjustments(
            table, actions, reference_date=reference_date
        )

    # 4. Calendar coverage check
    missing: list[dt.date] = []
    if ds.calendar and (start is not None or ordered):
        cal = CalendarRegistry.default().get(ds.calendar)
        cov_start = start or ordered[0][date_col]
        cov_end = end or ordered[-1][date_col]
        missing = cal.missing_sessions(cov_start, cov_end, merged_by_date.keys())
        if require_coverage and missing:
            raise IncompleteCoverageError(dataset_id, tuple(missing))

    receipt_ids = tuple(sorted({str(r["receipt_id"]) for r in ordered if r.get("receipt_id")}))
    return ReadResult(
        table=table,
        dataset_id=dataset_id,
        basis=basis,
        applied_splits=applied_splits,
        missing_sessions=tuple(missing),
        tiers_read=tuple(tiers_read),
        receipt_ids=receipt_ids,
    )
