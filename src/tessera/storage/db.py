"""SQLite WAL catalog, warm daily database, change audit, quarantine, and quota ledger."""

from __future__ import annotations

import datetime as dt
import sqlite3
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

from tessera.errors import QuotaExceededError
from tessera.models.types import (
    AssetClass,
    ChangeType,
    CorporateAction,
    DataChange,
    DataModel,
    Dataset,
    FrozenSnapshot,
    Interval,
    ListingStatus,
    LocationStatus,
    PartitionLocation,
    PriceBasis,
    QuarantineRow,
    Receipt,
    StorageTier,
)

__all__ = ["CatalogDB"]

_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS datasets (
    dataset_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    symbol TEXT NOT NULL,
    asset_class TEXT NOT NULL,
    model TEXT NOT NULL,
    interval TEXT NOT NULL,
    basis TEXT NOT NULL,
    calendar TEXT,
    currency TEXT,
    storage_tier TEXT NOT NULL,
    first_date TEXT,
    last_date TEXT,
    row_count INTEGER NOT NULL DEFAULT 0,
    pin_warm INTEGER NOT NULL DEFAULT 0,
    last_accessed_at TEXT,
    updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS partition_locations (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id) ON DELETE CASCADE,
    tier TEXT NOT NULL,
    partition_key TEXT NOT NULL,
    file_path TEXT,
    file_sha256 TEXT,
    min_date TEXT,
    max_date TEXT,
    row_count INTEGER NOT NULL DEFAULT 0,
    status TEXT NOT NULL DEFAULT 'active',
    verified_at TEXT,
    UNIQUE(dataset_id, tier, partition_key)
);

CREATE TABLE IF NOT EXISTS receipts (
    receipt_id TEXT PRIMARY KEY,
    source TEXT NOT NULL,
    endpoint TEXT NOT NULL,
    request_key TEXT NOT NULL,
    captured_at TEXT NOT NULL,
    http_status INTEGER NOT NULL,
    sha256 TEXT NOT NULL,
    body_bytes INTEGER NOT NULL,
    file_path TEXT NOT NULL,
    parse_status TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_receipts_lookup
    ON receipts(source, endpoint, request_key, captured_at);

CREATE TABLE IF NOT EXISTS daily_bars_warm (
    dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id) ON DELETE CASCADE,
    session TEXT NOT NULL,
    open REAL NOT NULL,
    high REAL NOT NULL,
    low REAL NOT NULL,
    close REAL NOT NULL,
    volume REAL NOT NULL,
    adjusted_close REAL,
    volume_split_adjusted INTEGER NOT NULL DEFAULT 0,
    receipt_id TEXT NOT NULL REFERENCES receipts(receipt_id),
    captured_at TEXT NOT NULL,
    PRIMARY KEY (dataset_id, session)
);

CREATE TABLE IF NOT EXISTS corporate_actions (
    dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id) ON DELETE CASCADE,
    event_key TEXT NOT NULL,
    action_type TEXT NOT NULL,
    ex_date TEXT NOT NULL,
    ratio_num INTEGER,
    ratio_den INTEGER,
    cash_amount TEXT,
    currency TEXT,
    declaration_date TEXT,
    pay_date TEXT,
    receipt_id TEXT NOT NULL REFERENCES receipts(receipt_id),
    captured_at TEXT NOT NULL,
    PRIMARY KEY (dataset_id, event_key)
);
CREATE INDEX IF NOT EXISTS idx_ca_ex_date ON corporate_actions(dataset_id, ex_date);

CREATE TABLE IF NOT EXISTS series_observations_warm (
    dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id) ON DELETE CASCADE,
    obs_date TEXT NOT NULL,
    value TEXT NOT NULL,
    unit TEXT,
    release_date TEXT,
    receipt_id TEXT NOT NULL REFERENCES receipts(receipt_id),
    captured_at TEXT NOT NULL,
    PRIMARY KEY (dataset_id, obs_date)
);

CREATE TABLE IF NOT EXISTS fundamentals_warm (
    dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id) ON DELETE CASCADE,
    period_end TEXT NOT NULL,
    filed_date TEXT NOT NULL,
    form TEXT NOT NULL,
    metric TEXT NOT NULL,
    value TEXT NOT NULL,
    unit TEXT NOT NULL,
    receipt_id TEXT NOT NULL REFERENCES receipts(receipt_id),
    captured_at TEXT NOT NULL,
    PRIMARY KEY (dataset_id, metric, period_end, filed_date, form, unit)
);
CREATE INDEX IF NOT EXISTS idx_fundamentals_period ON fundamentals_warm(dataset_id, period_end);

CREATE TABLE IF NOT EXISTS listings_warm (
    dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id) ON DELETE CASCADE,
    symbol TEXT NOT NULL,
    exchange TEXT NOT NULL,
    asset_type TEXT NOT NULL,
    currency TEXT NOT NULL,
    start_date TEXT,
    end_date TEXT,
    receipt_id TEXT NOT NULL REFERENCES receipts(receipt_id),
    captured_at TEXT NOT NULL,
    PRIMARY KEY (dataset_id, symbol, exchange, asset_type)
);

CREATE TABLE IF NOT EXISTS listing_events (
    dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id) ON DELETE CASCADE,
    observed_date TEXT NOT NULL,
    status TEXT NOT NULL,
    effective_date TEXT,
    exchange_mic TEXT,
    isin TEXT,
    evidence_note TEXT,
    receipt_id TEXT NOT NULL REFERENCES receipts(receipt_id),
    PRIMARY KEY (dataset_id, observed_date)
);

CREATE TABLE IF NOT EXISTS data_changes (
    change_id INTEGER PRIMARY KEY AUTOINCREMENT,
    dataset_id TEXT NOT NULL REFERENCES datasets(dataset_id) ON DELETE CASCADE,
    record_key TEXT NOT NULL,
    change_type TEXT NOT NULL,
    field_name TEXT,
    old_value TEXT,
    new_value TEXT,
    old_receipt_id TEXT,
    new_receipt_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_changes_dataset ON data_changes(dataset_id, recorded_at);

CREATE TABLE IF NOT EXISTS quarantine_rows (
    quarantine_id INTEGER PRIMARY KEY AUTOINCREMENT,
    receipt_id TEXT NOT NULL REFERENCES receipts(receipt_id),
    dataset_id TEXT,
    row_index INTEGER NOT NULL,
    record_date TEXT,
    reason TEXT NOT NULL,
    raw_snippet TEXT NOT NULL,
    recorded_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS quota_usage (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    source TEXT NOT NULL,
    quota_day TEXT NOT NULL,
    recorded_at TEXT NOT NULL,
    units INTEGER NOT NULL,
    kind TEXT NOT NULL,
    local_at_obs INTEGER NOT NULL DEFAULT 0,
    note TEXT
);
CREATE INDEX IF NOT EXISTS idx_quota_day ON quota_usage(source, quota_day, kind);

CREATE TABLE IF NOT EXISTS external_roots (
    root_id TEXT PRIMARY KEY,
    path TEXT NOT NULL UNIQUE,
    kind TEXT NOT NULL,
    mapping_json TEXT NOT NULL DEFAULT '{}',
    last_scan_at TEXT,
    status TEXT NOT NULL DEFAULT 'online',
    error_message TEXT
);

CREATE TABLE IF NOT EXISTS snapshots (
    snapshot_id TEXT PRIMARY KEY,
    name TEXT NOT NULL UNIQUE,
    created_at TEXT NOT NULL,
    basis TEXT NOT NULL,
    parquet_path TEXT NOT NULL,
    manifest_path TEXT NOT NULL,
    sha256 TEXT NOT NULL,
    row_count INTEGER NOT NULL,
    datasets_json TEXT NOT NULL DEFAULT '[]'
);

CREATE VIRTUAL TABLE IF NOT EXISTS catalog_fts USING fts5(
    dataset_id UNINDEXED,
    symbol,
    source,
    asset_class,
    model,
    interval,
    tokenize = 'trigram'
);
"""


def _iso_dt(value: dt.datetime | None) -> str | None:
    if value is None:
        return None
    if value.tzinfo is None:
        return value.replace(tzinfo=dt.UTC).isoformat()
    return value.astimezone(dt.UTC).isoformat()


def _parse_dt(value: str | None) -> dt.datetime | None:
    if not value:
        return None
    parsed = dt.datetime.fromisoformat(value)
    return parsed.replace(tzinfo=dt.UTC) if parsed.tzinfo is None else parsed.astimezone(dt.UTC)


def _iso_date(value: dt.date | None) -> str | None:
    return value.isoformat() if value is not None else None


def _parse_date(value: str | None) -> dt.date | None:
    return dt.date.fromisoformat(value) if value else None


def _utc_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC)


class CatalogDB:
    """SQLite WAL catalog and warm serving database (12 tables + FTS5)."""

    def __init__(self, path: Path | str, *, busy_timeout_ms: int = 5000) -> None:
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(
            str(self.path),
            timeout=busy_timeout_ms / 1000.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode = WAL")
        self._conn.execute("PRAGMA synchronous = NORMAL")
        self._conn.execute(f"PRAGMA busy_timeout = {int(busy_timeout_ms)}")
        self._conn.execute("PRAGMA foreign_keys = ON")
        self._conn.executescript(_SCHEMA_SQL)

    def close(self) -> None:
        """Close the underlying SQLite connection."""
        self._conn.close()

    @contextmanager
    def read(self) -> Iterator[sqlite3.Connection]:
        """Yield connection for read queries."""
        yield self._conn

    @contextmanager
    def write(self) -> Iterator[sqlite3.Connection]:
        """Execute mutations atomically inside BEGIN IMMEDIATE (EC-07)."""
        self._conn.execute("BEGIN IMMEDIATE")
        try:
            yield self._conn
            self._conn.execute("COMMIT")
        except Exception:
            self._conn.execute("ROLLBACK")
            raise

    # ── Datasets & FTS5 Discovery ─────────────────────────────────────────

    def upsert_dataset(self, ds: Dataset) -> None:
        """Insert or update a dataset entry and synchronize its FTS5 row."""
        now_iso = _iso_dt(ds.updated_at or _utc_now())
        with self.write() as conn:
            conn.execute(
                """
                INSERT INTO datasets (
                    dataset_id, source, symbol, asset_class, model, interval, basis,
                    calendar, currency, storage_tier, first_date, last_date, row_count,
                    pin_warm, last_accessed_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(dataset_id) DO UPDATE SET
                    basis = excluded.basis,
                    calendar = COALESCE(excluded.calendar, datasets.calendar),
                    currency = COALESCE(excluded.currency, datasets.currency),
                    storage_tier = excluded.storage_tier,
                    pin_warm = excluded.pin_warm,
                    updated_at = excluded.updated_at
                """,
                (
                    ds.dataset_id,
                    ds.source,
                    ds.symbol,
                    ds.asset_class.value,
                    ds.model.value,
                    ds.interval.value,
                    ds.basis.value,
                    ds.calendar,
                    ds.currency,
                    ds.storage_tier.value,
                    _iso_date(ds.first_date),
                    _iso_date(ds.last_date),
                    ds.row_count,
                    1 if ds.pin_warm else 0,
                    _iso_dt(ds.last_accessed_at),
                    now_iso,
                ),
            )
            conn.execute("DELETE FROM catalog_fts WHERE dataset_id = ?", (ds.dataset_id,))
            conn.execute(
                """
                INSERT INTO catalog_fts (dataset_id, symbol, source, asset_class, model, interval)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    ds.dataset_id,
                    ds.symbol,
                    ds.source,
                    ds.asset_class.value,
                    ds.model.value,
                    ds.interval.value,
                ),
            )

    def _row_to_dataset(self, row: sqlite3.Row) -> Dataset:
        return Dataset(
            dataset_id=row["dataset_id"],
            source=row["source"],
            symbol=row["symbol"],
            asset_class=AssetClass(row["asset_class"]),
            model=DataModel(row["model"]),
            interval=Interval(row["interval"]),
            basis=PriceBasis(row["basis"]),
            calendar=row["calendar"],
            currency=row["currency"],
            storage_tier=StorageTier(row["storage_tier"]),
            first_date=_parse_date(row["first_date"]),
            last_date=_parse_date(row["last_date"]),
            row_count=int(row["row_count"]),
            pin_warm=bool(row["pin_warm"]),
            last_accessed_at=_parse_dt(row["last_accessed_at"]),
            updated_at=_parse_dt(row["updated_at"]),
        )

    def get_dataset(self, dataset_id: str) -> Dataset | None:
        row = self._conn.execute(
            "SELECT * FROM datasets WHERE dataset_id = ?", (dataset_id,)
        ).fetchone()
        return self._row_to_dataset(row) if row is not None else None

    def list_datasets(self) -> list[Dataset]:
        rows = self._conn.execute("SELECT * FROM datasets ORDER BY dataset_id").fetchall()
        return [self._row_to_dataset(r) for r in rows]

    def touch_dataset_accessed(self, dataset_id: str, *, at: dt.datetime | None = None) -> None:
        with self.write() as conn:
            conn.execute(
                "UPDATE datasets SET last_accessed_at = ? WHERE dataset_id = ?",
                (_iso_dt(at or _utc_now()), dataset_id),
            )

    def search_catalog(
        self,
        query: str = "",
        *,
        source: str | None = None,
        model: DataModel | str | None = None,
        interval: Interval | str | None = None,
        asset_class: AssetClass | str | None = None,
        limit: int = 100,
    ) -> list[Dataset]:
        """Search catalog using FTS5 trigram index (or LIKE for <3-char queries) + typed filters."""
        clauses: list[str] = []
        params: list[Any] = []
        q = query.strip()
        if q:
            if len(q) >= 3:
                escaped = '"' + q.replace('"', '""') + '"'
                clauses.append(
                    "dataset_id IN (SELECT dataset_id FROM catalog_fts WHERE catalog_fts MATCH ?)"
                )
                params.append(escaped)
            else:
                clauses.append("(LOWER(symbol) LIKE ? OR LOWER(dataset_id) LIKE ?)")
                pat = f"%{q.lower()}%"
                params.extend([pat, pat])
        if source is not None:
            clauses.append("source = ?")
            params.append(source.strip().lower())
        if model is not None:
            clauses.append("model = ?")
            params.append(DataModel(model).value)
        if interval is not None:
            clauses.append("interval = ?")
            params.append(Interval(interval).value)
        if asset_class is not None:
            clauses.append("asset_class = ?")
            params.append(AssetClass(asset_class).value)

        where_sql = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        sql = f"SELECT * FROM datasets {where_sql} ORDER BY dataset_id LIMIT ?"
        params.append(limit)
        rows = self._conn.execute(sql, params).fetchall()
        return [self._row_to_dataset(r) for r in rows]

    # ── Receipts & Quarantine ─────────────────────────────────────────────

    def record_receipt(self, receipt: Receipt) -> None:
        with self.write() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO receipts (
                    receipt_id, source, endpoint, request_key, captured_at,
                    http_status, sha256, body_bytes, file_path, parse_status
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    receipt.receipt_id,
                    receipt.source,
                    receipt.endpoint,
                    receipt.request_key,
                    _iso_dt(receipt.captured_at),
                    receipt.http_status,
                    receipt.sha256,
                    receipt.body_bytes,
                    receipt.file_path,
                    receipt.parse_status.value,
                ),
            )

    def record_quarantine_rows(self, rows: Sequence[QuarantineRow]) -> None:
        if not rows:
            return
        now_iso = _iso_dt(_utc_now())
        with self.write() as conn:
            conn.executemany(
                """
                INSERT INTO quarantine_rows (
                    receipt_id, dataset_id, row_index, record_date, reason, raw_snippet, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                """,
                [
                    (
                        r.receipt_id,
                        r.dataset_id,
                        r.row_index,
                        _iso_date(r.record_date),
                        r.reason,
                        r.raw_snippet,
                        _iso_dt(r.recorded_at) or now_iso,
                    )
                    for r in rows
                ],
            )

    def get_quarantine_rows(self, receipt_id: str) -> list[QuarantineRow]:
        rows = self._conn.execute(
            "SELECT * FROM quarantine_rows WHERE receipt_id = ? ORDER BY row_index", (receipt_id,)
        ).fetchall()
        return [
            QuarantineRow(
                receipt_id=r["receipt_id"],
                dataset_id=r["dataset_id"],
                row_index=int(r["row_index"]),
                record_date=_parse_date(r["record_date"]),
                reason=r["reason"],
                raw_snippet=r["raw_snippet"],
                recorded_at=_parse_dt(r["recorded_at"]),
            )
            for r in rows
        ]

    # ── Warm Daily Bars, Corporate Actions, Series & Change Audit ─────────

    def refresh_dataset_stats(self, conn: sqlite3.Connection, dataset_id: str) -> None:
        """Recompute dataset min/max date, row count, and storage tier across warm + cold."""
        ds = conn.execute(
            "SELECT model FROM datasets WHERE dataset_id = ?", (dataset_id,)
        ).fetchone()
        if ds is None:
            return
        model = ds["model"]
        warm_min: str | None = None
        warm_max: str | None = None
        warm_cnt = 0

        if model == DataModel.DAILY_BARS.value:
            row = conn.execute(
                "SELECT MIN(session), MAX(session), COUNT(*) "
                "FROM daily_bars_warm WHERE dataset_id = ?",
                (dataset_id,),
            ).fetchone()
            warm_min, warm_max, warm_cnt = row[0], row[1], int(row[2])
        elif model == DataModel.SERIES_OBSERVATIONS.value:
            row = conn.execute(
                "SELECT MIN(obs_date), MAX(obs_date), COUNT(*) "
                "FROM series_observations_warm WHERE dataset_id = ?",
                (dataset_id,),
            ).fetchone()
            warm_min, warm_max, warm_cnt = row[0], row[1], int(row[2])
        elif model == DataModel.CORPORATE_ACTIONS.value:
            row = conn.execute(
                "SELECT MIN(ex_date), MAX(ex_date), COUNT(*) "
                "FROM corporate_actions WHERE dataset_id = ?",
                (dataset_id,),
            ).fetchone()
            warm_min, warm_max, warm_cnt = row[0], row[1], int(row[2])
        elif model == DataModel.FUNDAMENTALS.value:
            row = conn.execute(
                "SELECT MIN(period_end), MAX(period_end), COUNT(*) "
                "FROM fundamentals_warm WHERE dataset_id = ?",
                (dataset_id,),
            ).fetchone()
            warm_min, warm_max, warm_cnt = row[0], row[1], int(row[2])
        elif model == DataModel.LISTINGS.value:
            row = conn.execute(
                "SELECT MIN(start_date), MAX(end_date), COUNT(*) "
                "FROM listings_warm WHERE dataset_id = ?",
                (dataset_id,),
            ).fetchone()
            warm_min, warm_max, warm_cnt = row[0], row[1], int(row[2])

        cold = conn.execute(
            """
            SELECT MIN(min_date), MAX(max_date), COALESCE(SUM(row_count), 0), COUNT(*)
            FROM partition_locations
            WHERE dataset_id = ? AND tier = 'cold_parquet' AND status = 'active'
            """,
            (dataset_id,),
        ).fetchone()
        cold_min, cold_max, cold_cnt, cold_parts = cold[0], cold[1], int(cold[2]), int(cold[3])

        dates_min = [d for d in (warm_min, cold_min) if d]
        dates_max = [d for d in (warm_max, cold_max) if d]
        first_d = min(dates_min) if dates_min else None
        last_d = max(dates_max) if dates_max else None
        total_rows = warm_cnt + cold_cnt

        if warm_cnt > 0 and cold_parts > 0:
            tier = StorageTier.HYBRID.value
        elif cold_parts > 0:
            tier = StorageTier.COLD_PARQUET.value
        else:
            tier = StorageTier.WARM_DB.value

        conn.execute(
            """
            UPDATE datasets
            SET first_date = ?, last_date = ?, row_count = ?, storage_tier = ?, updated_at = ?
            WHERE dataset_id = ?
            """,
            (first_d, last_d, total_rows, tier, _iso_dt(_utc_now()), dataset_id),
        )

    def upsert_daily_bars(
        self, dataset_id: str, rows: Sequence[Mapping[str, Any]]
    ) -> list[DataChange]:
        """Upsert warm daily bars and record any changed values in data_changes (EC-01)."""
        if not rows:
            return []
        now = _utc_now()
        now_iso = _iso_dt(now)
        recorded_changes: list[DataChange] = []
        tracked_fields = ("open", "high", "low", "close", "volume", "adjusted_close")

        with self.write() as conn:
            sessions = [
                r["session"].isoformat() if isinstance(r["session"], dt.date) else str(r["session"])
                for r in rows
            ]
            placeholders = ",".join("?" for _ in sessions)
            existing_rows = conn.execute(
                "SELECT * FROM daily_bars_warm "
                f"WHERE dataset_id = ? AND session IN ({placeholders})",
                [dataset_id, *sessions],
            ).fetchall()
            existing = {r["session"]: r for r in existing_rows}

            for r in rows:
                sess = (
                    r["session"].isoformat()
                    if isinstance(r["session"], dt.date)
                    else str(r["session"])
                )
                cap_iso = (
                    _iso_dt(r["captured_at"])
                    if isinstance(r["captured_at"], dt.datetime)
                    else str(r["captured_at"])
                )
                prev = existing.get(sess)
                if prev is not None:
                    for fname in tracked_fields:
                        old_v = prev[fname]
                        new_v = r.get(fname)
                        if old_v != new_v:
                            chg = DataChange(
                                dataset_id=dataset_id,
                                record_key=sess,
                                change_type=ChangeType.CORRECTION,
                                field_name=fname,
                                old_value=None if old_v is None else str(old_v),
                                new_value=None if new_v is None else str(new_v),
                                old_receipt_id=prev["receipt_id"],
                                new_receipt_id=str(r["receipt_id"]),
                                reason="provider_correction",
                                recorded_at=now,
                            )
                            recorded_changes.append(chg)
                            conn.execute(
                                """
                                INSERT INTO data_changes (
                                    dataset_id, record_key, change_type, field_name,
                                    old_value, new_value, old_receipt_id, new_receipt_id,
                                    reason, recorded_at
                                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                                """,
                                (
                                    chg.dataset_id,
                                    chg.record_key,
                                    chg.change_type.value,
                                    chg.field_name,
                                    chg.old_value,
                                    chg.new_value,
                                    chg.old_receipt_id,
                                    chg.new_receipt_id,
                                    chg.reason,
                                    now_iso,
                                ),
                            )

                conn.execute(
                    """
                    INSERT INTO daily_bars_warm (
                        dataset_id, session, open, high, low, close, volume,
                        adjusted_close, volume_split_adjusted, receipt_id, captured_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(dataset_id, session) DO UPDATE SET
                        open = excluded.open,
                        high = excluded.high,
                        low = excluded.low,
                        close = excluded.close,
                        volume = excluded.volume,
                        adjusted_close = excluded.adjusted_close,
                        volume_split_adjusted = excluded.volume_split_adjusted,
                        receipt_id = excluded.receipt_id,
                        captured_at = excluded.captured_at
                    """,
                    (
                        dataset_id,
                        sess,
                        float(r["open"]),
                        float(r["high"]),
                        float(r["low"]),
                        float(r["close"]),
                        float(r["volume"]),
                        None if r.get("adjusted_close") is None else float(r["adjusted_close"]),
                        1 if r.get("volume_split_adjusted") else 0,
                        str(r["receipt_id"]),
                        cap_iso,
                    ),
                )
            self.refresh_dataset_stats(conn, dataset_id)
        return recorded_changes

    def upsert_corporate_actions(
        self, dataset_id: str, actions: Sequence[CorporateAction]
    ) -> list[DataChange]:
        """Upsert splits/dividends and log new/changed events in data_changes."""
        if not actions:
            return []
        now = _utc_now()
        now_iso = _iso_dt(now)
        changes: list[DataChange] = []

        with self.write() as conn:
            for act in actions:
                prev = conn.execute(
                    "SELECT * FROM corporate_actions WHERE dataset_id = ? AND event_key = ?",
                    (dataset_id, act.event_key),
                ).fetchone()
                is_split = act.action_type in ("split", "reverse_split", "stock_dividend")
                ctype = ChangeType.SPLIT_ADDED if is_split else ChangeType.DIVIDEND_ADDED
                summary = (
                    f"{act.ratio_num}/{act.ratio_den}"
                    if is_split
                    else f"{act.cash_amount} {act.currency or ''}".strip()
                )
                if prev is None:
                    chg = DataChange(
                        dataset_id=dataset_id,
                        record_key=act.event_key,
                        change_type=ctype,
                        field_name=act.action_type,
                        old_value=None,
                        new_value=summary,
                        old_receipt_id=None,
                        new_receipt_id=act.receipt_id,
                        reason="corporate_action_recorded",
                        recorded_at=now,
                    )
                    changes.append(chg)
                    conn.execute(
                        """
                        INSERT INTO data_changes (
                            dataset_id, record_key, change_type, field_name,
                            old_value, new_value, old_receipt_id, new_receipt_id,
                            reason, recorded_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            chg.dataset_id,
                            chg.record_key,
                            chg.change_type.value,
                            chg.field_name,
                            chg.old_value,
                            chg.new_value,
                            chg.old_receipt_id,
                            chg.new_receipt_id,
                            chg.reason,
                            now_iso,
                        ),
                    )
                conn.execute(
                    """
                    INSERT INTO corporate_actions (
                        dataset_id, event_key, action_type, ex_date, ratio_num, ratio_den,
                        cash_amount, currency, declaration_date, pay_date, receipt_id, captured_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(dataset_id, event_key) DO UPDATE SET
                        action_type = excluded.action_type,
                        ex_date = excluded.ex_date,
                        ratio_num = excluded.ratio_num,
                        ratio_den = excluded.ratio_den,
                        cash_amount = excluded.cash_amount,
                        currency = excluded.currency,
                        declaration_date = excluded.declaration_date,
                        pay_date = excluded.pay_date,
                        receipt_id = excluded.receipt_id,
                        captured_at = excluded.captured_at
                    """,
                    (
                        dataset_id,
                        act.event_key,
                        act.action_type,
                        _iso_date(act.ex_date),
                        act.ratio_num,
                        act.ratio_den,
                        act.cash_amount,
                        act.currency,
                        _iso_date(act.declaration_date),
                        _iso_date(act.pay_date),
                        act.receipt_id,
                        _iso_dt(act.captured_at or now),
                    ),
                )
            self.refresh_dataset_stats(conn, dataset_id)
        return changes

    def get_corporate_actions(
        self, source: str, symbol: str, *, asset_class: AssetClass | None = None
    ) -> list[CorporateAction]:
        """Return all corporate actions for ``(source, symbol)`` ordered by ex_date."""
        clauses = ["d.source = ?", "d.symbol = ?", "d.model = ?"]
        params: list[Any] = [source, symbol, DataModel.CORPORATE_ACTIONS.value]
        if asset_class is not None:
            clauses.append("d.asset_class = ?")
            params.append(asset_class.value)
        rows = self._conn.execute(
            f"""
            SELECT ca.* FROM corporate_actions ca
            JOIN datasets d ON d.dataset_id = ca.dataset_id
            WHERE {" AND ".join(clauses)}
            ORDER BY ca.ex_date, ca.event_key
            """,
            params,
        ).fetchall()
        return [
            CorporateAction(
                dataset_id=r["dataset_id"],
                event_key=r["event_key"],
                action_type=r["action_type"],
                ex_date=dt.date.fromisoformat(r["ex_date"]),
                ratio_num=r["ratio_num"],
                ratio_den=r["ratio_den"],
                cash_amount=r["cash_amount"],
                currency=r["currency"],
                declaration_date=_parse_date(r["declaration_date"]),
                pay_date=_parse_date(r["pay_date"]),
                receipt_id=r["receipt_id"],
                captured_at=_parse_dt(r["captured_at"]),
            )
            for r in rows
        ]

    def read_corporate_actions_warm(
        self,
        dataset_id: str,
        *,
        start: dt.date | None = None,
        end: dt.date | None = None,
    ) -> list[sqlite3.Row]:
        clauses = ["dataset_id = ?"]
        params: list[Any] = [dataset_id]
        if start is not None:
            clauses.append("ex_date >= ?")
            params.append(start.isoformat())
        if end is not None:
            clauses.append("ex_date <= ?")
            params.append(end.isoformat())
        return self._conn.execute(
            f"SELECT * FROM corporate_actions WHERE {' AND '.join(clauses)} "
            "ORDER BY ex_date, event_key",
            params,
        ).fetchall()

    def upsert_fundamentals(
        self, dataset_id: str, rows: Sequence[Mapping[str, Any]], *, receipt_id: str
    ) -> int:
        """Batch-upsert SEC EDGAR or similar fundamentals rows in one transaction."""
        if not rows:
            return 0
        now_iso = _iso_dt(_utc_now())
        params = [
            (
                dataset_id,
                _iso_date(r["period_end"])
                if isinstance(r["period_end"], dt.date)
                else str(r["period_end"]),
                _iso_date(r["filed_date"])
                if isinstance(r.get("filed_date"), dt.date)
                else str(r.get("filed_date") or ""),
                str(r.get("form") or ""),
                str(r["metric"]),
                str(r["value"]),
                str(r.get("unit") or ""),
                str(r.get("receipt_id") or receipt_id),
                _iso_dt(r["captured_at"])
                if isinstance(r.get("captured_at"), dt.datetime)
                else now_iso,
            )
            for r in rows
        ]
        with self.write() as conn:
            conn.executemany(
                """
                INSERT INTO fundamentals_warm (
                    dataset_id, period_end, filed_date, form, metric, value,
                    unit, receipt_id, captured_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(dataset_id, metric, period_end, filed_date, form, unit) DO UPDATE SET
                    value = excluded.value,
                    receipt_id = excluded.receipt_id,
                    captured_at = excluded.captured_at
                """,
                params,
            )
            self.refresh_dataset_stats(conn, dataset_id)
        return len(params)

    def read_fundamentals_warm(
        self,
        dataset_id: str,
        *,
        start: dt.date | None = None,
        end: dt.date | None = None,
    ) -> list[sqlite3.Row]:
        clauses = ["dataset_id = ?"]
        params: list[Any] = [dataset_id]
        if start is not None:
            clauses.append("period_end >= ?")
            params.append(start.isoformat())
        if end is not None:
            clauses.append("period_end <= ?")
            params.append(end.isoformat())
        return self._conn.execute(
            f"SELECT * FROM fundamentals_warm WHERE {' AND '.join(clauses)} "
            "ORDER BY period_end, metric, filed_date",
            params,
        ).fetchall()

    def upsert_listings(
        self, dataset_id: str, rows: Sequence[Mapping[str, Any]], *, receipt_id: str
    ) -> int:
        """Batch-upsert ticker listings rows (e.g. Tiingo supported tickers)."""
        if not rows:
            return 0
        now_iso = _iso_dt(_utc_now())
        params = [
            (
                dataset_id,
                str(r["symbol"]),
                str(r.get("exchange") or ""),
                str(r.get("asset_type") or ""),
                str(r.get("currency") or ""),
                _iso_date(r.get("start_date"))
                if isinstance(r.get("start_date"), dt.date)
                else (str(r["start_date"]) if r.get("start_date") else None),
                _iso_date(r.get("end_date"))
                if isinstance(r.get("end_date"), dt.date)
                else (str(r["end_date"]) if r.get("end_date") else None),
                str(r.get("receipt_id") or receipt_id),
                _iso_dt(r["captured_at"])
                if isinstance(r.get("captured_at"), dt.datetime)
                else now_iso,
            )
            for r in rows
        ]
        with self.write() as conn:
            conn.executemany(
                """
                INSERT INTO listings_warm (
                    dataset_id, symbol, exchange, asset_type, currency,
                    start_date, end_date, receipt_id, captured_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(dataset_id, symbol, exchange, asset_type) DO UPDATE SET
                    currency = excluded.currency,
                    start_date = excluded.start_date,
                    end_date = excluded.end_date,
                    receipt_id = excluded.receipt_id,
                    captured_at = excluded.captured_at
                """,
                params,
            )
            self.refresh_dataset_stats(conn, dataset_id)
        return len(params)

    def read_listings_warm(
        self,
        dataset_id: str,
        *,
        start: dt.date | None = None,
        end: dt.date | None = None,
    ) -> list[sqlite3.Row]:
        clauses = ["dataset_id = ?"]
        params: list[Any] = [dataset_id]
        if start is not None:
            clauses.append("(end_date IS NULL OR end_date >= ?)")
            params.append(start.isoformat())
        if end is not None:
            clauses.append("(start_date IS NULL OR start_date <= ?)")
            params.append(end.isoformat())
        return self._conn.execute(
            f"SELECT * FROM listings_warm WHERE {' AND '.join(clauses)} ORDER BY symbol, exchange",
            params,
        ).fetchall()

    def record_listing_event(
        self,
        dataset_id: str,
        *,
        observed_date: dt.date,
        status: ListingStatus,
        receipt_id: str,
        effective_date: dt.date | None = None,
        exchange_mic: str | None = None,
        isin: str | None = None,
        evidence_note: str | None = None,
    ) -> None:
        """Record a dated listing/delisting observation (EC-03)."""
        now_iso = _iso_dt(_utc_now())
        with self.write() as conn:
            conn.execute(
                """
                INSERT OR REPLACE INTO listing_events (
                    dataset_id, observed_date, status, effective_date,
                    exchange_mic, isin, evidence_note, receipt_id
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    dataset_id,
                    _iso_date(observed_date),
                    status.value,
                    _iso_date(effective_date),
                    exchange_mic,
                    isin,
                    evidence_note,
                    receipt_id,
                ),
            )
            if status in (ListingStatus.DELISTED_REPORTED, ListingStatus.DELISTED_CONFIRMED):
                conn.execute(
                    """
                    INSERT INTO data_changes (
                        dataset_id, record_key, change_type, field_name,
                        old_value, new_value, old_receipt_id, new_receipt_id,
                        reason, recorded_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        dataset_id,
                        _iso_date(observed_date),
                        ChangeType.DELISTING.value,
                        "status",
                        None,
                        status.value,
                        None,
                        receipt_id,
                        evidence_note or "listing_delisted",
                        now_iso,
                    ),
                )

    def get_changes(self, dataset_id: str) -> list[DataChange]:
        rows = self._conn.execute(
            "SELECT * FROM data_changes WHERE dataset_id = ? ORDER BY change_id", (dataset_id,)
        ).fetchall()
        return [
            DataChange(
                change_id=int(r["change_id"]),
                dataset_id=r["dataset_id"],
                record_key=r["record_key"],
                change_type=ChangeType(r["change_type"]),
                field_name=r["field_name"],
                old_value=r["old_value"],
                new_value=r["new_value"],
                old_receipt_id=r["old_receipt_id"],
                new_receipt_id=r["new_receipt_id"],
                reason=r["reason"],
                recorded_at=_parse_dt(r["recorded_at"]) or _utc_now(),
            )
            for r in rows
        ]

    # ── Partitions & Snapshots ────────────────────────────────────────────

    def get_partitions(
        self, dataset_id: str, *, tier: StorageTier | None = None
    ) -> list[PartitionLocation]:
        clauses = ["dataset_id = ?", "status = 'active'"]
        params: list[Any] = [dataset_id]
        if tier is not None:
            clauses.append("tier = ?")
            params.append(tier.value)
        rows = self._conn.execute(
            f"SELECT * FROM partition_locations "
            f"WHERE {' AND '.join(clauses)} ORDER BY partition_key",
            params,
        ).fetchall()
        return [
            PartitionLocation(
                location_id=int(r["id"]),
                dataset_id=r["dataset_id"],
                tier=StorageTier(r["tier"]),
                partition_key=r["partition_key"],
                file_path=r["file_path"],
                file_sha256=r["file_sha256"],
                min_date=_parse_date(r["min_date"]),
                max_date=_parse_date(r["max_date"]),
                row_count=int(r["row_count"]),
                status=LocationStatus(r["status"]),
                verified_at=_parse_dt(r["verified_at"]),
            )
            for r in rows
        ]

    def record_snapshot(self, snap: FrozenSnapshot) -> None:
        import json

        with self.write() as conn:
            conn.execute(
                """
                INSERT INTO snapshots (
                    snapshot_id, name, created_at, basis, parquet_path,
                    manifest_path, sha256, row_count, datasets_json
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    snap.snapshot_id,
                    snap.name,
                    _iso_dt(snap.created_at),
                    snap.basis.value,
                    snap.parquet_path,
                    snap.manifest_path,
                    snap.sha256,
                    snap.row_count,
                    json.dumps(list(snap.datasets)),
                ),
            )

    def get_snapshot(self, name: str) -> FrozenSnapshot | None:
        import json

        r = self._conn.execute("SELECT * FROM snapshots WHERE name = ?", (name,)).fetchone()
        if r is None:
            return None
        return FrozenSnapshot(
            snapshot_id=r["snapshot_id"],
            name=r["name"],
            created_at=_parse_dt(r["created_at"]) or _utc_now(),
            basis=PriceBasis(r["basis"]),
            parquet_path=r["parquet_path"],
            manifest_path=r["manifest_path"],
            sha256=r["sha256"],
            row_count=int(r["row_count"]),
            datasets=tuple(json.loads(r["datasets_json"])),
        )

    def list_snapshots(self) -> list[FrozenSnapshot]:
        import json

        rows = self._conn.execute("SELECT * FROM snapshots ORDER BY created_at DESC").fetchall()
        return [
            FrozenSnapshot(
                snapshot_id=r["snapshot_id"],
                name=r["name"],
                created_at=_parse_dt(r["created_at"]) or _utc_now(),
                basis=PriceBasis(r["basis"]),
                parquet_path=r["parquet_path"],
                manifest_path=r["manifest_path"],
                sha256=r["sha256"],
                row_count=int(r["row_count"]),
                datasets=tuple(json.loads(r["datasets_json"])),
            )
            for r in rows
        ]

    def upsert_series_observations(
        self, dataset_id: str, rows: Sequence[Mapping[str, Any]]
    ) -> list[DataChange]:
        """Upsert warm macro/index series observations and audit any value changes."""
        if not rows:
            return []
        now = _utc_now()
        now_iso = _iso_dt(now)
        changes: list[DataChange] = []
        with self.write() as conn:
            for r in rows:
                obs_d = (
                    r["obs_date"].isoformat()
                    if isinstance(r["obs_date"], dt.date)
                    else str(r["obs_date"])
                )
                cap_iso = (
                    _iso_dt(r["captured_at"])
                    if isinstance(r["captured_at"], dt.datetime)
                    else str(r["captured_at"])
                )
                rel_d = (
                    r["release_date"].isoformat()
                    if isinstance(r.get("release_date"), dt.date)
                    else r.get("release_date")
                )
                prev = conn.execute(
                    "SELECT value, receipt_id FROM series_observations_warm "
                    "WHERE dataset_id = ? AND obs_date = ?",
                    (dataset_id, obs_d),
                ).fetchone()
                new_val = str(r["value"])
                if prev is not None and prev["value"] != new_val:
                    chg = DataChange(
                        dataset_id=dataset_id,
                        record_key=obs_d,
                        change_type=ChangeType.CORRECTION,
                        field_name="value",
                        old_value=str(prev["value"]),
                        new_value=new_val,
                        old_receipt_id=str(prev["receipt_id"]),
                        new_receipt_id=str(r["receipt_id"]),
                        reason="provider_correction",
                        recorded_at=now,
                    )
                    changes.append(chg)
                    conn.execute(
                        """
                        INSERT INTO data_changes (
                            dataset_id, record_key, change_type, field_name,
                            old_value, new_value, old_receipt_id, new_receipt_id,
                            reason, recorded_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            chg.dataset_id,
                            chg.record_key,
                            chg.change_type.value,
                            chg.field_name,
                            chg.old_value,
                            chg.new_value,
                            chg.old_receipt_id,
                            chg.new_receipt_id,
                            chg.reason,
                            now_iso,
                        ),
                    )
                conn.execute(
                    """
                    INSERT INTO series_observations_warm (
                        dataset_id, obs_date, value, unit, release_date, receipt_id, captured_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(dataset_id, obs_date) DO UPDATE SET
                        value = excluded.value,
                        unit = excluded.unit,
                        release_date = COALESCE(
                            excluded.release_date, series_observations_warm.release_date
                        ),
                        receipt_id = excluded.receipt_id,
                        captured_at = excluded.captured_at
                    """,
                    (
                        dataset_id,
                        obs_d,
                        new_val,
                        r.get("unit"),
                        rel_d,
                        str(r["receipt_id"]),
                        cap_iso,
                    ),
                )
            self.refresh_dataset_stats(conn, dataset_id)
        return changes

    def was_fetched_on_day(
        self, source: str, endpoint: str, request_key: str, day_utc: dt.date
    ) -> bool:
        """Return True if a receipt for this request was already recorded on ``day_utc`` (EC-01)."""
        prefix = day_utc.isoformat()
        row = self._conn.execute(
            """
            SELECT 1 FROM receipts
            WHERE source = ? AND endpoint = ? AND request_key = ?
              AND substr(captured_at, 1, 10) = ?
              AND parse_status IN ('ok', 'partial', 'empty')
            LIMIT 1
            """,
            (source, endpoint, request_key, prefix),
        ).fetchone()
        return row is not None

    def upsert_external_root(
        self,
        root_id: str,
        path: str,
        kind: str,
        *,
        mapping_json: str = "{}",
        status: str = "online",
        error_message: str | None = None,
    ) -> None:
        now_iso = _iso_dt(_utc_now())
        with self.write() as conn:
            conn.execute(
                """
                INSERT INTO external_roots (
                    root_id, path, kind, mapping_json, last_scan_at, status, error_message
                ) VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(root_id) DO UPDATE SET
                    mapping_json = excluded.mapping_json,
                    last_scan_at = excluded.last_scan_at,
                    status = excluded.status,
                    error_message = excluded.error_message
                """,
                (root_id, path, kind, mapping_json, now_iso, status, error_message),
            )

    def list_external_roots(self) -> list[dict[str, Any]]:
        rows = self._conn.execute("SELECT * FROM external_roots ORDER BY root_id").fetchall()
        return [dict(r) for r in rows]

    def record_external_dataset(self, ds: Dataset, partitions: Sequence[PartitionLocation]) -> None:
        """Register an external read-only dataset and its physical partitions in the catalog."""
        now_iso = _iso_dt(_utc_now())
        with self.write() as conn:
            conn.execute(
                """
                INSERT INTO datasets (
                    dataset_id, source, symbol, asset_class, model, interval, basis,
                    calendar, currency, storage_tier, first_date, last_date, row_count,
                    pin_warm, last_accessed_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'external_readonly', ?, ?, ?, 0, NULL, ?)
                ON CONFLICT(dataset_id) DO UPDATE SET
                    first_date = excluded.first_date,
                    last_date = excluded.last_date,
                    row_count = excluded.row_count,
                    storage_tier = 'external_readonly',
                    updated_at = excluded.updated_at
                """,
                (
                    ds.dataset_id,
                    ds.source,
                    ds.symbol,
                    ds.asset_class.value,
                    ds.model.value,
                    ds.interval.value,
                    ds.basis.value,
                    ds.calendar,
                    ds.currency,
                    _iso_date(ds.first_date),
                    _iso_date(ds.last_date),
                    ds.row_count,
                    now_iso,
                ),
            )
            conn.execute("DELETE FROM catalog_fts WHERE dataset_id = ?", (ds.dataset_id,))
            conn.execute(
                """
                INSERT INTO catalog_fts (dataset_id, symbol, source, asset_class, model, interval)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                (
                    ds.dataset_id,
                    ds.symbol,
                    ds.source,
                    ds.asset_class.value,
                    ds.model.value,
                    ds.interval.value,
                ),
            )
            conn.executemany(
                """
                INSERT INTO partition_locations (
                    dataset_id, tier, partition_key, file_path, file_sha256,
                    min_date, max_date, row_count, status, verified_at
                ) VALUES (?, 'external_readonly', ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(dataset_id, tier, partition_key) DO UPDATE SET
                    file_path = excluded.file_path,
                    file_sha256 = excluded.file_sha256,
                    min_date = excluded.min_date,
                    max_date = excluded.max_date,
                    row_count = excluded.row_count,
                    status = excluded.status,
                    verified_at = excluded.verified_at
                """,
                [
                    (
                        ds.dataset_id,
                        part.partition_key,
                        part.file_path,
                        part.file_sha256,
                        _iso_date(part.min_date),
                        _iso_date(part.max_date),
                        part.row_count,
                        part.status.value,
                        now_iso,
                    )
                    for part in partitions
                ],
            )

    def record_external_datasets(
        self, items: Sequence[tuple[Dataset, Sequence[PartitionLocation]]]
    ) -> None:
        """Batch-record external read-only datasets and partitions in one transaction."""
        if not items:
            return
        now_iso = _iso_dt(_utc_now())
        ds_params = [
            (
                ds.dataset_id,
                ds.source,
                ds.symbol,
                ds.asset_class.value,
                ds.model.value,
                ds.interval.value,
                ds.basis.value,
                ds.calendar,
                ds.currency,
                _iso_date(ds.first_date),
                _iso_date(ds.last_date),
                ds.row_count,
                now_iso,
            )
            for ds, _ in items
        ]
        fts_del = [(ds.dataset_id,) for ds, _ in items]
        fts_ins = [
            (
                ds.dataset_id,
                ds.symbol,
                ds.source,
                ds.asset_class.value,
                ds.model.value,
                ds.interval.value,
            )
            for ds, _ in items
        ]
        part_params = [
            (
                ds.dataset_id,
                part.partition_key,
                part.file_path,
                part.file_sha256,
                _iso_date(part.min_date),
                _iso_date(part.max_date),
                part.row_count,
                part.status.value,
                now_iso,
            )
            for ds, parts in items
            for part in parts
        ]
        with self.write() as conn:
            conn.executemany(
                """
                INSERT INTO datasets (
                    dataset_id, source, symbol, asset_class, model, interval, basis,
                    calendar, currency, storage_tier, first_date, last_date,
                    row_count, pin_warm, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, 'external_readonly', ?, ?, ?, 0, ?)
                ON CONFLICT(dataset_id) DO UPDATE SET
                    first_date = excluded.first_date,
                    last_date = excluded.last_date,
                    row_count = excluded.row_count,
                    storage_tier = 'external_readonly',
                    updated_at = excluded.updated_at
                """,
                ds_params,
            )
            conn.executemany("DELETE FROM catalog_fts WHERE dataset_id = ?", fts_del)
            conn.executemany(
                """
                INSERT INTO catalog_fts (dataset_id, symbol, source, asset_class, model, interval)
                VALUES (?, ?, ?, ?, ?, ?)
                """,
                fts_ins,
            )
            if part_params:
                conn.executemany(
                    """
                    INSERT INTO partition_locations (
                        dataset_id, tier, partition_key, file_path, file_sha256,
                        min_date, max_date, row_count, status, verified_at
                    ) VALUES (?, 'external_readonly', ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(dataset_id, tier, partition_key) DO UPDATE SET
                        file_path = excluded.file_path,
                        file_sha256 = excluded.file_sha256,
                        min_date = excluded.min_date,
                        max_date = excluded.max_date,
                        row_count = excluded.row_count,
                        status = excluded.status,
                        verified_at = excluded.verified_at
                    """,
                    part_params,
                )

    # ── Quota Ledger (EC-08: timestamp & delta clamping inside BEGIN IMMEDIATE) ──

    def _effective_day_usage(self, conn: sqlite3.Connection, source: str, quota_day: str) -> int:
        local_total = int(
            conn.execute(
                """
                SELECT COALESCE(SUM(units), 0) FROM quota_usage
                WHERE source = ? AND quota_day = ? AND kind = 'request'
                """,
                (source, quota_day),
            ).fetchone()[0]
        )
        obs = conn.execute(
            """
            SELECT units, local_at_obs FROM quota_usage
            WHERE source = ? AND quota_day = ? AND kind = 'provider_observation'
            ORDER BY id DESC LIMIT 1
            """,
            (source, quota_day),
        ).fetchone()
        if obs is None:
            return local_total
        observed = int(obs["units"])
        local_then = int(obs["local_at_obs"])
        return max(local_total, observed + max(0, local_total - local_then))

    def quota_used_today(
        self, source: str, *, reset_tz: str = "UTC", now_utc: dt.datetime | None = None
    ) -> int:
        now = (now_utc or _utc_now()).astimezone(dt.UTC)
        day = now.astimezone(ZoneInfo(reset_tz)).date().isoformat()
        return self._effective_day_usage(self._conn, source, day)

    def record_quota_observation(
        self,
        source: str,
        observed_units: int,
        *,
        reset_tz: str = "UTC",
        now_utc: dt.datetime | None = None,
        note: str | None = None,
    ) -> None:
        with self.write() as conn:
            now = (now_utc or _utc_now()).astimezone(dt.UTC)
            day = now.astimezone(ZoneInfo(reset_tz)).date().isoformat()
            local_now = int(
                conn.execute(
                    """
                    SELECT COALESCE(SUM(units), 0) FROM quota_usage
                    WHERE source = ? AND quota_day = ? AND kind = 'request'
                    """,
                    (source, day),
                ).fetchone()[0]
            )
            conn.execute(
                """
                INSERT INTO quota_usage (
                    source, quota_day, recorded_at, units, kind, local_at_obs, note
                ) VALUES (?, ?, ?, ?, 'provider_observation', ?, ?)
                """,
                (source, day, now.isoformat(), int(observed_units), local_now, note),
            )

    def reserve_quota(
        self,
        source: str,
        units: int,
        *,
        daily_limit: int | None = None,
        per_minute_limit: int | None = None,
        reset_tz: str = "UTC",
        now_utc: dt.datetime | None = None,
    ) -> None:
        """Atomically check & reserve provider quota inside BEGIN IMMEDIATE (EC-08)."""
        with self.write() as conn:
            now = (now_utc or _utc_now()).astimezone(dt.UTC)
            day = now.astimezone(ZoneInfo(reset_tz)).date().isoformat()

            if daily_limit is not None:
                used = self._effective_day_usage(conn, source, day)
                if used + units > daily_limit:
                    raise QuotaExceededError(
                        source,
                        f"Daily quota exceeded for {source}: "
                        f"{used} + {units} > {daily_limit} ({day})",
                    )

            if per_minute_limit is not None:
                cutoff = (now - dt.timedelta(seconds=60)).isoformat()
                recent = int(
                    conn.execute(
                        """
                        SELECT COALESCE(SUM(units), 0) FROM quota_usage
                        WHERE source = ? AND kind = 'request' AND recorded_at >= ?
                        """,
                        (source, cutoff),
                    ).fetchone()[0]
                )
                if recent + units > per_minute_limit:
                    raise QuotaExceededError(
                        source,
                        f"Per-minute limit exceeded for {source}: "
                        f"{recent} + {units} > {per_minute_limit}",
                        retry_after_s=60.0,
                    )

            conn.execute(
                """
                INSERT INTO quota_usage (source, quota_day, recorded_at, units, kind, local_at_obs)
                VALUES (?, ?, ?, ?, 'request', 0)
                """,
                (source, day, now.isoformat(), int(units)),
            )
