# 02 — Domain Model, Relational Schema & Parquet Layout

## 1. Domain Class Diagram

```mermaid
classDiagram
    class Dataset {
        +dataset_id: str
        +source: str
        +symbol: str
        +asset_class: AssetClass
        +model: DataModel
        +interval: Interval
        +basis: PriceBasis
        +calendar: str | None
        +currency: str | None
        +storage_tier: StorageTier
        +first_date: date | None
        +last_date: date | None
        +row_count: int
        +last_accessed_at: datetime | None
        +pin_warm: bool
        +updated_at: datetime
    }

    class Receipt {
        +receipt_id: str
        +source: str
        +endpoint: str
        +request_key: str
        +captured_at: datetime
        +http_status: int
        +sha256: str
        +body_bytes: int
        +file_path: str
        +parse_status: ParseStatus
    }

    class DataChange {
        +change_id: int
        +dataset_id: str
        +record_key: str
        +change_type: ChangeType
        +field_name: str | None
        +old_value: str | None
        +new_value: str | None
        +old_receipt_id: str | None
        +new_receipt_id: str
        +reason: str
        +recorded_at: datetime
    }

    class QuarantineRow {
        +quarantine_id: int
        +receipt_id: str
        +dataset_id: str | None
        +row_index: int
        +record_date: date | None
        +reason: str
        +raw_snippet: str
        +recorded_at: datetime
    }

    class Subscription {
        +sub_id: str
        +source: str
        +symbol: str
        +model: DataModel
        +interval: Interval
        +cadence: str
        +history_start: date | None
        +lookback_days: int
        +pin_warm: bool
        +status: SubStatus
    }

    class PartitionLocation {
        +location_id: int
        +dataset_id: str
        +tier: StorageTier
        +partition_key: str
        +file_path: str | None
        +file_sha256: str | None
        +min_date: date | None
        +max_date: date | None
        +row_count: int
        +status: LocationStatus
    }

    class FrozenSnapshot {
        +snapshot_id: str
        +name: str
        +created_at: datetime
        +manifest_path: str
        +parquet_path: str
        +sha256: str
        +datasets_json: str
        +basis: PriceBasis
        +row_count: int
    }

    class ReadResult {
        +table: ArrowTable
        +dataset_id: str
        +basis: PriceBasis
        +applied_splits: list~AppliedSplit~
        +missing_sessions: list~date~
        +sources_used: list~str~
        +tiers_read: list~StorageTier~
        +receipt_ids: list~str~
    }

    Dataset "1" --> "*" PartitionLocation : stored in
    Dataset "1" --> "*" DataChange : audited by
    Receipt "1" --> "*" DataChange : proves
    Receipt "1" --> "*" QuarantineRow : rejects
    Subscription "*" --> "0..1" Dataset : feeds
    FrozenSnapshot "*" --> "*" Dataset : freezes
    Dataset ..> ReadResult : queried as
```

### Canonical Enums (Unambiguous Product Identity)
- **`AssetClass`**: `equity`, `etf`, `cash_index`, `future`, `option`, `fx`, `macro`, `fundamental`
  *(prevents ever confusing `SPX` cash index, `SPY` ETF, `ES` future, and `SPX` option chains)*
- **`DataModel`**: `daily_bars`, `intraday_bars`, `option_chains`, `corporate_actions`,
  `series_observations`, `fundamentals`, `listings`
- **`Interval`**: `1d`, `1min`, `2min`, `5min`, `30s`, `tick`, `eod`, `event`, `quarterly`, `snapshot`
- **`PriceBasis`**: `raw`, `split_only`, `provider_adjusted`, `none`
- **`StorageTier`**: `warm_db`, `cold_parquet`, `hybrid` *(warm DB + archived years in Parquet)*,
  `external_readonly`

---

## 2. Relational Database Schema (`catalog.sqlite`, 10 Core Tables)

Designed for **SQLite WAL** (and portable standard SQL). No 35-table revision-chain machinery.

```mermaid
erDiagram
    datasets ||--o{ partition_locations : has
    datasets ||--o{ daily_bars_warm : stores_warm
    datasets ||--o{ corporate_actions : has_events
    datasets ||--o{ series_observations_warm : stores_warm
    datasets ||--o{ listing_events : tracks
    datasets ||--o{ data_changes : audits
    receipts ||--o{ quarantine_rows : records
    receipts ||--o{ data_changes : evidences

    datasets {
        TEXT dataset_id PK "canonical: source:model:interval:asset_class:symbol"
        TEXT source
        TEXT symbol
        TEXT asset_class
        TEXT model
        TEXT interval
        TEXT basis
        TEXT calendar
        TEXT currency
        TEXT storage_tier
        TEXT first_date
        TEXT last_date
        INTEGER row_count
        INTEGER pin_warm
        TEXT last_accessed_at
        TEXT updated_at
    }

    partition_locations {
        INTEGER id PK
        TEXT dataset_id FK
        TEXT tier "warm_db | cold_parquet | external_readonly"
        TEXT partition_key "e.g. 2024 or external_root_id"
        TEXT file_path "relative to archive root or external path"
        TEXT file_sha256
        TEXT min_date
        TEXT max_date
        INTEGER row_count
        TEXT status "active | offline | retired"
        TEXT verified_at
    }

    receipts {
        TEXT receipt_id PK "uuid or deterministic hash"
        TEXT source
        TEXT endpoint
        TEXT request_key
        TEXT captured_at
        INTEGER http_status
        TEXT sha256
        INTEGER body_bytes
        TEXT file_path
        TEXT parse_status "ok | partial | empty | rejected"
    }

    daily_bars_warm {
        TEXT dataset_id PK
        TEXT session PK "YYYY-MM-DD"
        REAL open
        REAL high
        REAL low
        REAL close
        REAL volume
        REAL adjusted_close
        INTEGER volume_split_adjusted "0 or 1"
        TEXT receipt_id FK
        TEXT captured_at
    }

    corporate_actions {
        TEXT dataset_id PK
        TEXT event_key PK "action_type:ex_date:ratio_or_amount"
        TEXT action_type "split | reverse_split | stock_dividend | cash_dividend | spinoff"
        TEXT ex_date
        TEXT ratio_num "exact Decimal text"
        TEXT ratio_den "exact Decimal text"
        TEXT cash_amount "exact Decimal text"
        TEXT currency
        TEXT declaration_date
        TEXT pay_date
        TEXT receipt_id FK
        TEXT captured_at
    }

    series_observations_warm {
        TEXT dataset_id PK
        TEXT obs_date PK "YYYY-MM-DD"
        TEXT value "exact Decimal text"
        TEXT unit
        TEXT release_date "nullable known publication date"
        TEXT receipt_id FK
        TEXT captured_at
    }

    listing_events {
        TEXT dataset_id PK
        TEXT observed_date PK
        TEXT status "active | delisted_reported | delisted_confirmed"
        TEXT effective_date "nullable dated evidence"
        TEXT exchange_mic
        TEXT isin
        TEXT evidence_note
        TEXT receipt_id FK
    }

    data_changes {
        INTEGER change_id PK
        TEXT dataset_id FK
        TEXT record_key
        TEXT change_type "correction | split_added | dividend_added | delisting | archive_move"
        TEXT field_name
        TEXT old_value
        TEXT new_value
        TEXT old_receipt_id
        TEXT new_receipt_id
        TEXT reason
        TEXT recorded_at
    }

    quarantine_rows {
        INTEGER quarantine_id PK
        TEXT receipt_id FK
        TEXT dataset_id
        INTEGER row_index
        TEXT record_date
        TEXT reason
        TEXT raw_snippet
        TEXT recorded_at
    }

    quota_usage {
        INTEGER id PK
        TEXT source
        TEXT quota_day "YYYY-MM-DD in provider reset TZ"
        TEXT recorded_at
        INTEGER units
        TEXT kind "request | provider_observation"
        TEXT note
    }
```

Plus two tiny auxiliary tables inside the same SQLite DB:
- `external_roots` (`root_id`, `path`, `kind` [`parquet_dir` | `sqlite_db` | `postgres_dsn`],
  `mapping_json`, `last_scan_at`, `status` [`online` | `offline` | `partial`], `error_message`)
- `snapshots` (`snapshot_id`, `name`, `created_at`, `basis`, `parquet_path`, `manifest_path`,
  `sha256`, `row_count`)
- `catalog_fts` (SQLite `FTS5` virtual table with `trigram` tokenizer over `dataset_id`, `symbol`,
  `source`, `asset_class`, `model`, `interval`, `notes` — instant `< 20 ms` lookup across 1M+
  entries).

*(Total: **12 simple tables + 1 FTS5 index** — clean, inspectable with any SQLite browser.)*

---

## 3. Canonical Disk & Parquet Layout

One clean, human-readable directory structure under `TESSERA_HOME` (with optional separate
`archive_root` on an external SSD such as `/Volumes/ExternalSSD/...`):

```text
<TESSERA_HOME>/
├── config.toml                       # Data-home settings, archive_root, tiering & quota limits
├── subscriptions.toml                # Central list of what is fetched & how often (plain TOML)
├── catalog.sqlite                    # Warm DB + catalog + FTS5 + audit + quota (WAL mode)
├── DATA_MAP.md                       # Auto-generated human/agent summary of all holdings
├── receipts/                         # Immutable compressed raw provider responses
│   └── <source>/<endpoint>/<YYYY>/<MM>/<receipt_id>.gz
└── snapshots/                        # Explicitly frozen backtest inputs
    └── <snapshot_name>/
        ├── data.parquet
        └── manifest.json

<ARCHIVE_ROOT>/                       # Can equal <TESSERA_HOME>/archive or sit on external SSD
├── daily_bars/
│   └── source=<src>/asset=<cls>/year=<YYYY>/data.parquet
├── intraday_bars/
│   └── source=<src>/interval=<1min|5min>/asset=<cls>/symbol=<SYM>/year=<YYYY>/data.parquet
├── option_chains/
│   └── source=<src>/interval=<eod|2min>/underlying=<SYM>/year=<YYYY>/month=<MM>/data.parquet
├── series_observations/
│   └── source=<src>/year=<YYYY>/data.parquet
├── fundamentals/
│   └── source=<src>/symbol=<SYM>/facts.parquet
└── consolidation/
    └── retirement-manifests/         # Verified lists of legacy duplicates awaiting explicit delete confirmation
        └── <run_id>.json
```

### Why This Parquet Layout Works
- **Daily bars & macro series** (relatively small per year): partitioned by `source / asset / year`
  -> avoids the "100,000 tiny files" problem while keeping DuckDB predicate pushdown instant via
  Parquet row-group min/max statistics on `(symbol, session)`.
- **Intraday bars** (large, e.g., 30 GB across 20k symbols or multi-year index minutes): partitioned
  by `source / interval / asset / symbol / year` (or `date` for full-market bulk dumps) -> reading
  5 years of one index touches 5 files instead of scanning 30 GB!
- **Option chains** (huge, millions of contracts): partitioned by `underlying / year / month` ->
  a 1-week or 1-quarter backtest touches only 1–3 files and streams in constant RAM via DuckDB.
- **No per-candle receipt chain:** Minute and option Parquet rows carry one lightweight `receipt_id`
  (or file-level Parquet footer metadata `tessera.receipt_id` / `tessera.source` / `tessera.basis`)
  so provenance cost is **O(1) per file/batch**, never O(rows).
