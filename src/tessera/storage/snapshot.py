"""Immutable backtest input snapshots (UML Sequence 5)."""

from __future__ import annotations

import datetime as dt
import json
import uuid
from pathlib import Path
from typing import Any

import pyarrow as pa

from tessera.config import TesseraConfig
from tessera.errors import SnapshotIntegrityError, ValidationError
from tessera.models import FrozenSnapshot, PriceBasis
from tessera.storage.db import CatalogDB
from tessera.storage.parquet import sanitize_segment, sha256_file, write_parquet_atomic
from tessera.storage.query import query_parquet, read_dataset

__all__ = ["SnapshotManager"]


class SnapshotManager:
    """Freezes and verifies immutable backtest input snapshots."""

    def __init__(self, db: CatalogDB, config: TesseraConfig) -> None:
        self.db = db
        self.config = config

    def freeze(
        self,
        name: str,
        *,
        dataset_id: str,
        start: dt.date | None = None,
        end: dt.date | None = None,
        basis: PriceBasis = PriceBasis.SPLIT_ONLY,
        require_coverage: bool = True,
    ) -> FrozenSnapshot:
        """Read a dataset and persist an immutable Parquet snapshot + JSON manifest."""
        safe_name = sanitize_segment(name)
        if self.db.get_snapshot(safe_name) is not None:
            raise ValidationError(
                f"Snapshot {safe_name!r} already exists (snapshots are immutable)"
            )

        snap_dir = self.config.snapshots_dir / safe_name
        if snap_dir.exists():
            raise ValidationError(f"Snapshot directory already exists: {snap_dir}")

        result = read_dataset(
            self.db,
            self.config,
            dataset_id,
            start=start,
            end=end,
            basis=basis,
            require_coverage=require_coverage,
        )
        pq_path = snap_dir / "data.parquet"
        manifest_path = snap_dir / "manifest.json"
        _, digest, row_count = write_parquet_atomic(
            result.table,
            pq_path,
            metadata={"tessera.snapshot": safe_name, "tessera.basis": basis.value},
        )
        created_at = dt.datetime.now(dt.UTC)
        manifest: dict[str, Any] = {
            "snapshot_id": uuid.uuid4().hex,
            "name": safe_name,
            "created_at": created_at.isoformat(),
            "dataset_id": dataset_id,
            "start": start.isoformat() if start else None,
            "end": end.isoformat() if end else None,
            "basis": basis.value,
            "row_count": row_count,
            "sha256": digest,
            "receipt_ids": list(result.receipt_ids),
            "applied_splits": [
                {
                    "event_key": sp.event_key,
                    "ex_date": sp.ex_date.isoformat(),
                    "ratio": f"{sp.ratio.num}/{sp.ratio.den}",
                    "receipt_id": sp.receipt_id,
                }
                for sp in result.applied_splits
            ],
        }
        manifest_path.write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")

        frozen = FrozenSnapshot(
            snapshot_id=manifest["snapshot_id"],
            name=safe_name,
            created_at=created_at,
            basis=basis,
            parquet_path=str(pq_path),
            manifest_path=str(manifest_path),
            sha256=digest,
            row_count=row_count,
            datasets=(dataset_id,),
        )
        self.db.record_snapshot(frozen)
        return frozen

    def load(self, name: str) -> tuple[pa.Table, dict[str, Any]]:
        """Verify SHA-256 integrity of a frozen snapshot and return ``(table, manifest)``."""
        snap = self.db.get_snapshot(name)
        if snap is None:
            raise SnapshotIntegrityError(f"Unknown snapshot: {name!r}")
        pq_path = Path(snap.parquet_path)
        manifest_path = Path(snap.manifest_path)
        if not pq_path.is_file() or not manifest_path.is_file():
            raise SnapshotIntegrityError(f"Snapshot files missing for {name!r}")

        manifest: dict[str, Any] = json.loads(manifest_path.read_text(encoding="utf-8"))
        actual_sha = sha256_file(pq_path)
        if actual_sha != snap.sha256 or actual_sha != manifest.get("sha256"):
            raise SnapshotIntegrityError(
                f"Snapshot {name!r} failed SHA-256 integrity check "
                f"(expected {snap.sha256}, got {actual_sha})"
            )
        return query_parquet([pq_path]), manifest
