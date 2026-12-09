"""DuckDB consolidation, deduplication, conflict reporting & safe retirement (Seq 4, EC-11)."""

from __future__ import annotations

import datetime as dt
import json
import uuid
from collections.abc import Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import duckdb

from tessera.config import TesseraConfig, probe_path_accessible
from tessera.errors import DatasetNotFoundError, StorageError, ValidationError
from tessera.models import (
    DataModel,
    Dataset,
    Interval,
    LocationStatus,
    PartitionLocation,
    StorageTier,
    make_dataset_id,
)
from tessera.storage.db import CatalogDB
from tessera.storage.parquet import canonical_parquet_path, sha256_file, write_parquet_atomic

__all__ = [
    "ConflictSample",
    "ConsolidationEngine",
    "ConsolidationReport",
    "RetireReport",
]


@dataclass(frozen=True, slots=True)
class ConflictSample:
    """One detected key where two legacy sources disagree on at least one value column."""

    key: dict[str, Any]
    winner_source: str
    loser_source: str
    differing_columns: tuple[str, ...]


@dataclass(slots=True)
class ConsolidationReport:
    """Outcome of a dry-run or applied consolidation."""

    run_id: str
    dry_run: bool
    target_dataset_id: str
    source_dataset_ids: tuple[str, ...]
    input_rows: int
    unique_rows: int
    exact_duplicates: int
    conflict_count: int
    conflict_samples: list[ConflictSample] = field(default_factory=list)
    canonical_files: list[str] = field(default_factory=list)
    verified: bool = False
    retirement_manifest_path: str | None = None


@dataclass(slots=True)
class RetireReport:
    """Outcome of processing a retirement manifest."""

    manifest_path: str
    confirm_delete: bool
    eligible_files: int
    deleted: int
    already_missing: int


def _q(ident: str) -> str:
    return '"' + ident.replace('"', '""') + '"'


def _lit(text: str) -> str:
    return "'" + text.replace("'", "''") + "'"


class ConsolidationEngine:
    """Merges overlapping Parquet holdings into canonical layout via in-memory DuckDB."""

    def __init__(self, db: CatalogDB, config: TesseraConfig) -> None:
        self.db = db
        self.config = config

    def consolidate(
        self,
        *,
        dataset_ids: Sequence[str],
        target_source: str,
        natural_key: Sequence[str],
        value_cols: Sequence[str],
        date_col: str,
        dry_run: bool = True,
        max_conflict_samples: int = 50,
    ) -> ConsolidationReport:
        """Deduplicate ``dataset_ids`` in priority order (first = highest priority, EC-11)."""
        if not dataset_ids:
            raise ValidationError("consolidate requires at least one dataset_id")
        if not natural_key:
            raise ValidationError("consolidate requires at least one natural_key column")

        datasets: list[Dataset] = []
        source_entries: list[tuple[int, str, Path, dt.date | None, dt.date | None]] = []
        all_legacy_files: list[Path] = []

        for rank, ds_id in enumerate(dataset_ids):
            ds = self.db.get_dataset(ds_id)
            if ds is None:
                raise DatasetNotFoundError(f"Dataset not found for consolidation: {ds_id}")
            datasets.append(ds)
            parts = self.db.get_partitions(ds_id)
            for p in parts:
                if not p.file_path or "#" in p.file_path:
                    continue
                fp = Path(p.file_path)
                if not fp.is_absolute():
                    fp = self.config.archive_root / fp
                if fp.is_file():
                    source_entries.append((rank, ds.source, fp, p.min_date, p.max_date))
                    all_legacy_files.append(fp)

        if not source_entries:
            raise StorageError(f"No readable Parquet files found for datasets: {list(dataset_ids)}")

        ref = datasets[0]
        target_ds_id = make_dataset_id(
            target_source, ref.model, ref.interval, ref.asset_class, ref.symbol
        )
        run_id = uuid.uuid4().hex[:12]
        by_month = ref.model == DataModel.OPTION_CHAINS and ref.interval != Interval.EOD

        # Bucket files by (year, month) or (year, None) when every file falls cleanly inside
        # one bucket and date_col is part of natural_key -> bounded RAM on 100M+ row archives!
        can_bucket = date_col in natural_key and all(
            dmin is not None
            and dmax is not None
            and (
                (dmin.year, dmin.month) == (dmax.year, dmax.month)
                if by_month
                else dmin.year == dmax.year
            )
            for _, _, _, dmin, dmax in source_entries
        )

        buckets: dict[tuple[int | None, int | None], dict[tuple[int, str], list[Path]]] = {}
        for rank, src_name, fp, dmin, _dmax in source_entries:
            if can_bucket and dmin is not None:
                bkey: tuple[int | None, int | None] = (dmin.year, dmin.month if by_month else None)
            else:
                bkey = (None, None)
            buckets.setdefault(bkey, {}).setdefault((rank, src_name), []).append(fp)

        if not dry_run:
            probe_path_accessible(
                self.config.archive_root, timeout_s=self.config.mount_probe_timeout_s
            )

        total_input_rows = 0
        total_unique_rows = 0
        total_conflict_count = 0
        conflicts: list[ConflictSample] = []
        canonical_files: list[str] = []
        written_entries: list[dict[str, Any]] = []
        written_partitions: list[PartitionLocation] = []
        verified_total = 0

        nk_sql = ", ".join(_q(c) for c in natural_key)
        date_expr = f"CAST({_q(date_col)} AS DATE)"

        for bkey in sorted(buckets, key=lambda k: (k[0] or 0, k[1] or 0)):
            rank_map = buckets[bkey]
            con = duckdb.connect(":memory:")
            con.execute("SET TimeZone = 'UTC'")
            try:
                union_parts: list[str] = []
                for (rank, src_name), files in sorted(rank_map.items()):
                    file_list_sql = "[" + ", ".join(_lit(str(f)) for f in files) + "]"
                    has_hive = any("=" in part for part in files[0].parts[:-1])
                    hive_flag = "true" if has_hive else "false"
                    union_parts.append(
                        f"SELECT *, {int(rank)} AS _priority, {_lit(src_name)} AS _src "
                        f"FROM read_parquet({file_list_sql}, hive_partitioning = {hive_flag})"
                    )

                con.execute(f"CREATE TEMP VIEW staged AS {' UNION ALL BY NAME '.join(union_parts)}")

                all_cols = [
                    r[0]
                    for r in con.execute("DESCRIBE staged").fetchall()
                    if r[0] not in ("_priority", "_src")
                ]
                data_cols_sql = ", ".join(_q(c) for c in all_cols)
                val_cols_eff = [c for c in value_cols if c in all_cols]

                rows_in = con.execute("SELECT COUNT(*) FROM staged").fetchall()
                b_input = int(rows_in[0][0]) if rows_in else 0
                total_input_rows += b_input

                # Deterministic winner per natural key by priority order
                con.execute(
                    f"""
                    CREATE TEMP TABLE deduped AS
                    SELECT * FROM (
                        SELECT *, ROW_NUMBER() OVER (
                            PARTITION BY {nk_sql} ORDER BY _priority ASC
                        ) AS _rn
                        FROM staged
                    ) WHERE _rn = 1
                    """
                )
                rows_uniq = con.execute("SELECT COUNT(*) FROM deduped").fetchall()
                b_unique = int(rows_uniq[0][0]) if rows_uniq else 0
                total_unique_rows += b_unique

                # Classify every duplicate row as exact duplicate vs genuine value conflict (EC-11)
                if val_cols_eff and b_input > b_unique:
                    diff_expr = " OR ".join(
                        f"(s.{_q(c)} IS DISTINCT FROM d.{_q(c)})" for c in val_cols_eff
                    )
                    join_expr = " AND ".join(
                        f"(s.{_q(c)} IS NOT DISTINCT FROM d.{_q(c)})" for c in natural_key
                    )
                    c_rows = con.execute(
                        f"""
                        SELECT COUNT(*) FROM staged s
                        JOIN deduped d ON {join_expr}
                        WHERE ({diff_expr})
                        """
                    ).fetchall()
                    b_conflicts = int(c_rows[0][0]) if c_rows else 0
                    total_conflict_count += b_conflicts

                    rem_samples = max_conflict_samples - len(conflicts)
                    if b_conflicts > 0 and rem_samples > 0:
                        sel_keys = ", ".join(f"d.{_q(c)}" for c in natural_key)
                        sel_diffs = ", ".join(
                            f"(s.{_q(c)} IS DISTINCT FROM d.{_q(c)})" for c in val_cols_eff
                        )
                        sample_rows = con.execute(
                            f"""
                            SELECT {sel_keys}, d._src, s._src, {sel_diffs}
                            FROM staged s
                            JOIN deduped d ON {join_expr}
                            WHERE ({diff_expr})
                            LIMIT ?
                            """,
                            [rem_samples],
                        ).fetchall()
                        nk_len = len(natural_key)
                        for row in sample_rows:
                            key_dict = {natural_key[i]: str(row[i]) for i in range(nk_len)}
                            winner_src = str(row[nk_len])
                            loser_src = str(row[nk_len + 1])
                            diff_cols = tuple(
                                val_cols_eff[j]
                                for j in range(len(val_cols_eff))
                                if bool(row[nk_len + 2 + j])
                            )
                            conflicts.append(
                                ConflictSample(
                                    key=key_dict,
                                    winner_source=winner_src,
                                    loser_source=loser_src,
                                    differing_columns=diff_cols,
                                )
                            )

                if dry_run:
                    continue

                if bkey[0] is not None:
                    part_rows: list[tuple[int, int | None]] = [(bkey[0], bkey[1])]
                elif by_month:
                    part_rows = [
                        (int(r[0]), int(r[1]))
                        for r in con.execute(
                            f"SELECT DISTINCT EXTRACT(YEAR FROM {date_expr})::INT, "
                            f"EXTRACT(MONTH FROM {date_expr})::INT "
                            "FROM deduped ORDER BY 1, 2"
                        ).fetchall()
                    ]
                else:
                    part_rows = [
                        (int(r[0]), None)
                        for r in con.execute(
                            f"SELECT DISTINCT EXTRACT(YEAR FROM {date_expr})::INT "
                            "FROM deduped ORDER BY 1"
                        ).fetchall()
                    ]

                for yr, mon in part_rows:
                    if bkey[0] is not None:
                        part_tbl = con.sql(
                            f"SELECT {data_cols_sql} FROM deduped ORDER BY {nk_sql}"
                        ).to_arrow_table()
                    elif by_month and mon is not None:
                        part_tbl = con.sql(
                            f"SELECT {data_cols_sql} FROM deduped "
                            f"WHERE EXTRACT(YEAR FROM {date_expr})::INT = ? "
                            f"AND EXTRACT(MONTH FROM {date_expr})::INT = ? "
                            f"ORDER BY {nk_sql}",
                            params=[yr, mon],
                        ).to_arrow_table()
                    else:
                        part_tbl = con.sql(
                            f"SELECT {data_cols_sql} FROM deduped "
                            f"WHERE EXTRACT(YEAR FROM {date_expr})::INT = ? "
                            f"ORDER BY {nk_sql}",
                            params=[yr],
                        ).to_arrow_table()

                    if by_month and mon is not None:
                        pq_path = canonical_parquet_path(
                            self.config.archive_root,
                            model=ref.model,
                            source=target_source,
                            asset_class=ref.asset_class,
                            symbol=ref.symbol,
                            year=yr,
                            month=mon,
                            interval=ref.interval,
                        )
                        pkey = f"{yr:04d}-{mon:02d}"
                    else:
                        pq_path = canonical_parquet_path(
                            self.config.archive_root,
                            model=ref.model,
                            source=target_source,
                            asset_class=ref.asset_class,
                            symbol=ref.symbol,
                            year=yr,
                            interval=ref.interval,
                        )
                        pkey = f"{yr:04d}"

                    _, digest, nrows = write_parquet_atomic(
                        part_tbl,
                        pq_path,
                        metadata={
                            "tessera.dataset_id": target_ds_id,
                            "tessera.source": target_source,
                            "tessera.model": ref.model.value,
                            "tessera.consolidation_run": run_id,
                        },
                    )
                    # Readback verification via DuckDB
                    check_rows = con.execute(
                        f"SELECT COUNT(*), MIN({date_expr}), MAX({date_expr}) "
                        "FROM read_parquet(?, hive_partitioning = false)",
                        [str(pq_path)],
                    ).fetchall()
                    check = check_rows[0] if check_rows else None
                    if check is None or int(check[0]) != nrows:
                        raise StorageError(f"Consolidation readback mismatch on {pq_path}")

                    verified_total += int(check[0])
                    dmin = (
                        check[1].date()
                        if isinstance(check[1], dt.datetime)
                        else (
                            check[1]
                            if isinstance(check[1], dt.date)
                            else (dt.date.fromisoformat(str(check[1])[:10]) if check[1] else None)
                        )
                    )
                    dmax = (
                        check[2].date()
                        if isinstance(check[2], dt.datetime)
                        else (
                            check[2]
                            if isinstance(check[2], dt.date)
                            else (dt.date.fromisoformat(str(check[2])[:10]) if check[2] else None)
                        )
                    )
                    rel_p = str(pq_path.relative_to(self.config.archive_root))
                    canonical_files.append(str(pq_path))
                    written_entries.append(
                        {
                            "path": str(pq_path),
                            "relative_path": rel_p,
                            "sha256": digest,
                            "rows": nrows,
                        }
                    )
                    written_partitions.append(
                        PartitionLocation(
                            dataset_id=target_ds_id,
                            tier=StorageTier.COLD_PARQUET,
                            partition_key=pkey,
                            file_path=rel_p,
                            file_sha256=digest,
                            min_date=dmin if isinstance(dmin, dt.date) else None,
                            max_date=dmax if isinstance(dmax, dt.date) else None,
                            row_count=nrows,
                            status=LocationStatus.ACTIVE,
                        )
                    )
            finally:
                con.close()

        total_dups = total_input_rows - total_unique_rows
        exact_duplicates = max(0, total_dups - total_conflict_count)
        report = ConsolidationReport(
            run_id=run_id,
            dry_run=dry_run,
            target_dataset_id=target_ds_id,
            source_dataset_ids=tuple(dataset_ids),
            input_rows=total_input_rows,
            unique_rows=total_unique_rows,
            exact_duplicates=exact_duplicates,
            conflict_count=total_conflict_count,
            conflict_samples=conflicts,
            canonical_files=canonical_files,
        )

        if dry_run:
            return report

        if verified_total != total_unique_rows:
            raise StorageError(
                "Consolidation row count mismatch: "
                f"expected {total_unique_rows}, got {verified_total}"
            )
        report.verified = True

        # Register canonical dataset and cold partitions in catalog
        mins = [p.min_date for p in written_partitions if p.min_date is not None]
        maxs = [p.max_date for p in written_partitions if p.max_date is not None]
        canon_ds = Dataset(
            dataset_id=target_ds_id,
            source=target_source.lower(),
            symbol=ref.symbol,
            asset_class=ref.asset_class,
            model=ref.model,
            interval=ref.interval,
            basis=ref.basis,
            calendar=ref.calendar,
            currency=ref.currency,
            storage_tier=StorageTier.COLD_PARQUET,
            first_date=min(mins) if mins else None,
            last_date=max(maxs) if maxs else None,
            row_count=verified_total,
        )
        self.db.upsert_dataset(canon_ds)
        now_iso = dt.datetime.now(dt.UTC).isoformat()
        with self.db.write() as conn:
            for p in written_partitions:
                conn.execute(
                    """
                    INSERT INTO partition_locations (
                        dataset_id, tier, partition_key, file_path, file_sha256,
                        min_date, max_date, row_count, status, verified_at
                    ) VALUES (?, 'cold_parquet', ?, ?, ?, ?, ?, ?, 'active', ?)
                    ON CONFLICT(dataset_id, tier, partition_key) DO UPDATE SET
                        file_path = excluded.file_path,
                        file_sha256 = excluded.file_sha256,
                        min_date = excluded.min_date,
                        max_date = excluded.max_date,
                        row_count = excluded.row_count,
                        status = 'active',
                        verified_at = excluded.verified_at
                    """,
                    (
                        p.dataset_id,
                        p.partition_key,
                        p.file_path,
                        p.file_sha256,
                        p.min_date.isoformat() if p.min_date else None,
                        p.max_date.isoformat() if p.max_date else None,
                        p.row_count,
                        now_iso,
                    ),
                )
            self.db.refresh_dataset_stats(conn, target_ds_id)

        # Write retirement manifest — NEVER deletes legacy files automatically!
        manifest_dir = self.config.archive_root / "consolidation" / "retirement-manifests"
        manifest_dir.mkdir(parents=True, exist_ok=True)
        manifest_path = manifest_dir / f"{run_id}.json"
        manifest_payload = {
            "run_id": run_id,
            "created_at": now_iso,
            "target_dataset_id": target_ds_id,
            "source_dataset_ids": list(dataset_ids),
            "input_rows": total_input_rows,
            "unique_rows": total_unique_rows,
            "exact_duplicates": exact_duplicates,
            "conflict_count": total_conflict_count,
            "conflict_samples": [
                {
                    "key": c.key,
                    "winner_source": c.winner_source,
                    "loser_source": c.loser_source,
                    "differing_columns": list(c.differing_columns),
                }
                for c in conflicts
            ],
            "canonical_outputs": written_entries,
            "legacy_files_superseded": [str(f) for f in sorted(set(all_legacy_files))],
            "deleted": False,
        }
        manifest_path.write_text(json.dumps(manifest_payload, indent=2) + "\n", encoding="utf-8")
        report.retirement_manifest_path = str(manifest_path)
        return report

    def retire_from_manifest(
        self, manifest_path: Path | str, *, confirm_delete: bool = False
    ) -> RetireReport:
        """Delete superseded legacy files ONLY after verifying canonical SHA-256 & owner OK."""
        mpath = Path(manifest_path)
        if not mpath.is_file():
            raise StorageError(f"Retirement manifest not found: {mpath}")
        payload = json.loads(mpath.read_text(encoding="utf-8"))
        legacy_files = [Path(p) for p in payload.get("legacy_files_superseded", [])]
        canonical_outputs = payload.get("canonical_outputs", [])

        if not confirm_delete:
            return RetireReport(
                manifest_path=str(mpath),
                confirm_delete=False,
                eligible_files=len(legacy_files),
                deleted=0,
                already_missing=sum(1 for f in legacy_files if not f.exists()),
            )

        # Verify EVERY canonical output file still exists & matches its SHA-256 BEFORE deleting!
        for entry in canonical_outputs:
            cpath = Path(entry["path"])
            if not cpath.is_file():
                raise StorageError(f"Refusing retirement: canonical file missing: {cpath}")
            actual = sha256_file(cpath)
            if actual != entry["sha256"]:
                raise StorageError(
                    f"Refusing retirement: canonical SHA-256 mismatch on {cpath} "
                    f"(expected {entry['sha256']}, got {actual})"
                )

        deleted = 0
        missing = 0
        for lf in legacy_files:
            if lf.is_file():
                lf.unlink()
                deleted += 1
            else:
                missing += 1

        payload["deleted"] = True
        payload["deleted_at"] = dt.datetime.now(dt.UTC).isoformat()
        mpath.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
        return RetireReport(
            manifest_path=str(mpath),
            confirm_delete=True,
            eligible_files=len(legacy_files),
            deleted=deleted,
            already_missing=missing,
        )
