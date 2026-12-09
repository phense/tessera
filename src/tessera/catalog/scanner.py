"""Read-only external legacy root scanner & overlap detector (UML Seq 4 Stage 1, EC-10/11)."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import sqlite3
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import duckdb
import pyarrow.parquet as pq

from tessera.config import TesseraConfig, probe_path_accessible
from tessera.errors import ArchiveOfflineError
from tessera.models import (
    AssetClass,
    DataModel,
    Dataset,
    Interval,
    LocationStatus,
    PartitionLocation,
    PriceBasis,
    StorageTier,
    make_dataset_id,
)
from tessera.storage.db import CatalogDB

__all__ = ["OverlapGroup", "ScanReport", "detect_overlaps", "register_legacy_root"]


@dataclass(frozen=True, slots=True)
class ScanReport:
    """Summary of registering/scanning an external legacy store."""

    root_id: str
    path: str
    kind: str
    status: str
    files_scanned: int
    datasets_found: int
    error: str | None = None


@dataclass(frozen=True, slots=True)
class OverlapGroup:
    """One (symbol, model, interval, asset_class) present across multiple datasets/sources."""

    symbol: str
    model: DataModel
    interval: Interval
    asset_class: AssetClass
    dataset_ids: tuple[str, ...]


def _root_id_for(path: Path, kind: str) -> str:
    h = hashlib.sha256(f"{kind}:{path.resolve()}".encode()).hexdigest()[:12]
    return f"{kind}:{path.name}:{h}"


def _quote_ident(name: str) -> str:
    return '"' + name.replace('"', '""') + '"'


def _to_date(val: Any) -> dt.date | None:
    if val is None:
        return None
    if isinstance(val, dt.datetime):
        return val.date()
    if isinstance(val, dt.date):
        return val
    try:
        return dt.date.fromisoformat(str(val)[:10])
    except ValueError:
        return None


def register_legacy_root(
    db: CatalogDB,
    config: TesseraConfig,
    path: Path | str,
    *,
    kind: str = "parquet_dir",
    source: str | None = None,
    model: DataModel = DataModel.DAILY_BARS,
    interval: Interval = Interval.D1,
    asset_class: AssetClass = AssetClass.EQUITY,
    basis: PriceBasis = PriceBasis.RAW,
    symbol_col: str | None = None,
    date_col: str | None = None,
) -> ScanReport:
    """Read-only inventory of an external Parquet directory or SQLite DB (EC-10 safe)."""
    target = Path(path).expanduser().resolve()
    root_id = _root_id_for(target, kind)
    src = (source or target.stem or "legacy").strip().lower()
    mapping = {
        "source": src,
        "model": model.value,
        "interval": interval.value,
        "asset_class": asset_class.value,
        "basis": basis.value,
        "symbol_col": symbol_col,
        "date_col": date_col,
    }

    try:
        probe_path_accessible(target, timeout_s=config.mount_probe_timeout_s)
    except ArchiveOfflineError as exc:
        # EC-10: mark root offline, NEVER delete existing catalog metadata!
        db.upsert_external_root(
            root_id,
            str(target),
            kind,
            mapping_json=json.dumps(mapping),
            status="offline",
            error_message=str(exc),
        )
        return ScanReport(
            root_id=root_id,
            path=str(target),
            kind=kind,
            status="offline",
            files_scanned=0,
            datasets_found=0,
            error=str(exc),
        )

    if kind == "parquet_dir":
        files_n, ds_n = _scan_parquet_dir(
            db,
            target,
            root_id=root_id,
            source=src,
            model=model,
            interval=interval,
            asset_class=asset_class,
            basis=basis,
            symbol_col=symbol_col,
            date_col=date_col,
        )
    elif kind == "sqlite_db":
        files_n, ds_n = _scan_sqlite_db(
            db,
            target,
            root_id=root_id,
            source=src,
            model=model,
            interval=interval,
            asset_class=asset_class,
            basis=basis,
        )
    else:
        raise ValueError(f"Unsupported legacy root kind: {kind!r} (expected parquet_dir|sqlite_db)")

    db.upsert_external_root(
        root_id, str(target), kind, mapping_json=json.dumps(mapping), status="online"
    )
    return ScanReport(
        root_id=root_id,
        path=str(target),
        kind=kind,
        status="online",
        files_scanned=files_n,
        datasets_found=ds_n,
    )


def _hive_values(rel_parts: tuple[str, ...]) -> dict[str, str]:
    """Extract lowercase key=value pairs from Hive directory segments."""
    out: dict[str, str] = {}
    for seg in rel_parts[:-1]:
        if "=" in seg:
            k, v = seg.split("=", 1)
            k = k.strip().lower()
            v = v.strip()
            if k and v:
                out[k] = v
    return out


_FAST_HIVE_FOOTER_LIMIT = 2000


def _walk_parquet_files(root: Path) -> list[Path]:
    """Fast os.walk discovery of *.parquet files sorted deterministically."""
    found: list[Path] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames.sort()
        for fn in filenames:
            if fn.endswith(".parquet"):
                found.append(Path(dirpath) / fn)
    found.sort()
    return found


def _scan_parquet_dir(
    db: CatalogDB,
    root: Path,
    *,
    root_id: str,
    source: str,
    model: DataModel,
    interval: Interval,
    asset_class: AssetClass,
    basis: PriceBasis,
    symbol_col: str | None,
    date_col: str | None,
) -> tuple[int, int]:
    pq_files = _walk_parquet_files(root)
    if not pq_files:
        return 0, 0
    read_hive_footers = len(pq_files) <= _FAST_HIVE_FOOTER_LIMIT

    con: duckdb.DuckDBPyConnection | None = None
    by_symbol: dict[str, list[PartitionLocation]] = {}
    try:
        for pq_file in pq_files:
            rel = pq_file.relative_to(root)
            rel_key = f"{root_id}:{rel}"
            f_str = str(pq_file)

            hive = _hive_values(rel.parts)
            hive_sym: str | None = None
            if symbol_col and symbol_col.lower() in hive:
                hive_sym = hive[symbol_col.lower()]
            else:
                for cand in ("symbol", "ticker", "underlying"):
                    if cand in hive:
                        hive_sym = hive[cand]
                        break

            hive_date: dt.date | None = None
            if date_col and date_col.lower() in hive:
                hive_date = _to_date(hive[date_col.lower()])
            else:
                for cand in ("date", "session", "obs_date"):
                    if cand in hive:
                        hive_date = _to_date(hive[cand])
                        if hive_date is not None:
                            break

            # Fast footer-only path (or zero-I/O path for giant >2k-file Hive trees)
            if hive_sym is not None and hive_date is not None:
                cnt = int(pq.read_metadata(pq_file).num_rows) if read_hive_footers else 0
                by_symbol.setdefault(hive_sym, []).append(
                    PartitionLocation(
                        dataset_id="",
                        tier=StorageTier.EXTERNAL_READONLY,
                        partition_key=rel_key,
                        file_path=f_str,
                        min_date=hive_date,
                        max_date=hive_date,
                        row_count=cnt,
                        status=LocationStatus.ACTIVE,
                    )
                )
                continue

            if con is None:
                con = duckdb.connect(":memory:")
                con.execute("SET TimeZone = 'UTC'")

            cols = [
                r[0]
                for r in con.execute(
                    "DESCRIBE SELECT * FROM read_parquet(?, hive_partitioning = false)", [f_str]
                ).fetchall()
            ]
            s_col = symbol_col if symbol_col and symbol_col in cols else None
            d_col = date_col if date_col and date_col in cols else None
            if d_col is None:
                for candidate in ("session", "date", "timestamp", "obs_date"):
                    if candidate in cols:
                        d_col = candidate
                        break

            if s_col is not None:
                date_expr = (
                    f"MIN({_quote_ident(d_col)}), MAX({_quote_ident(d_col)})"
                    if d_col
                    else "NULL, NULL"
                )
                rows = con.execute(
                    f"SELECT CAST({_quote_ident(s_col)} AS VARCHAR), COUNT(*), {date_expr} "
                    f"FROM read_parquet(?, hive_partitioning = false) GROUP BY 1",
                    [f_str],
                ).fetchall()
                for sym_val, cnt, dmin, dmax in rows:
                    sym = str(sym_val)
                    by_symbol.setdefault(sym, []).append(
                        PartitionLocation(
                            dataset_id="",
                            tier=StorageTier.EXTERNAL_READONLY,
                            partition_key=f"{rel_key}:{sym}",
                            file_path=f_str,
                            min_date=_to_date(dmin) or hive_date,
                            max_date=_to_date(dmax) or hive_date,
                            row_count=int(cnt),
                            status=LocationStatus.ACTIVE,
                        )
                    )
            else:
                sym = hive_sym or pq_file.stem
                if d_col is not None:
                    stat_rows = con.execute(
                        f"SELECT COUNT(*), MIN({_quote_ident(d_col)}), MAX({_quote_ident(d_col)}) "
                        f"FROM read_parquet(?, hive_partitioning = false)",
                        [f_str],
                    ).fetchall()
                    cnt, dmin, dmax = stat_rows[0] if stat_rows else (0, None, None)
                    min_d = _to_date(dmin) or hive_date
                    max_d = _to_date(dmax) or hive_date
                else:
                    cnt = int(pq.read_metadata(pq_file).num_rows)
                    min_d = hive_date
                    max_d = hive_date
                by_symbol.setdefault(sym, []).append(
                    PartitionLocation(
                        dataset_id="",
                        tier=StorageTier.EXTERNAL_READONLY,
                        partition_key=rel_key,
                        file_path=f_str,
                        min_date=min_d,
                        max_date=max_d,
                        row_count=int(cnt),
                        status=LocationStatus.ACTIVE,
                    )
                )
    finally:
        if con is not None:
            con.close()

    batch: list[tuple[Dataset, list[PartitionLocation]]] = []
    for sym, parts in by_symbol.items():
        ds_id = make_dataset_id(source, model, interval, asset_class, sym)
        mins = [p.min_date for p in parts if p.min_date is not None]
        maxs = [p.max_date for p in parts if p.max_date is not None]
        fixed_parts = [
            PartitionLocation(
                dataset_id=ds_id,
                tier=p.tier,
                partition_key=p.partition_key,
                file_path=p.file_path,
                min_date=p.min_date,
                max_date=p.max_date,
                row_count=p.row_count,
                status=p.status,
            )
            for p in parts
        ]
        ds = Dataset(
            dataset_id=ds_id,
            source=source,
            symbol=sym,
            asset_class=asset_class,
            model=model,
            interval=interval,
            basis=basis,
            storage_tier=StorageTier.EXTERNAL_READONLY,
            first_date=min(mins) if mins else None,
            last_date=max(maxs) if maxs else None,
            row_count=sum(p.row_count for p in parts),
        )
        batch.append((ds, fixed_parts))

    db.record_external_datasets(batch)
    return len(pq_files), len(by_symbol)


def _scan_sqlite_db(
    db: CatalogDB,
    db_file: Path,
    *,
    root_id: str,
    source: str,
    model: DataModel,
    interval: Interval,
    asset_class: AssetClass,
    basis: PriceBasis,
) -> tuple[int, int]:
    uri = f"file:{db_file}?mode=ro"
    con = sqlite3.connect(uri, uri=True)
    found = 0
    try:
        tables = [
            r[0]
            for r in con.execute(
                "SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'"
            ).fetchall()
        ]
        for tbl in tables:
            qtbl = _quote_ident(tbl)
            cnt = int(con.execute(f"SELECT COUNT(*) FROM {qtbl}").fetchone()[0])
            sym = f"{db_file.stem}.{tbl}"
            ds_id = make_dataset_id(source, model, interval, asset_class, sym)
            ds = Dataset(
                dataset_id=ds_id,
                source=source,
                symbol=sym,
                asset_class=asset_class,
                model=model,
                interval=interval,
                basis=basis,
                storage_tier=StorageTier.EXTERNAL_READONLY,
                row_count=cnt,
            )
            part = PartitionLocation(
                dataset_id=ds_id,
                tier=StorageTier.EXTERNAL_READONLY,
                partition_key=f"{root_id}:{tbl}",
                file_path=f"{db_file}#{tbl}",
                row_count=cnt,
                status=LocationStatus.ACTIVE,
            )
            db.record_external_dataset(ds, [part])
            found += 1
    finally:
        con.close()
    return 1, found


def detect_overlaps(db: CatalogDB) -> list[OverlapGroup]:
    """Identify identical (symbol, model, interval, asset_class) present across >1 dataset."""
    groups: dict[tuple[str, DataModel, Interval, AssetClass], list[str]] = {}
    for ds in db.list_datasets():
        key = (ds.symbol, ds.model, ds.interval, ds.asset_class)
        groups.setdefault(key, []).append(ds.dataset_id)

    overlaps = [
        OverlapGroup(
            symbol=sym,
            model=mod,
            interval=iv,
            asset_class=ac,
            dataset_ids=tuple(sorted(ds_ids)),
        )
        for (sym, mod, iv, ac), ds_ids in sorted(groups.items())
        if len(ds_ids) > 1
    ]
    return overlaps
