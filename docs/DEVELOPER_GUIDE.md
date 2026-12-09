# Tessera Developer Guide & Reference

[Docs Home](README.md) · [User Guide](USER_GUIDE.md) · **Developer Guide** · [Features](FEATURES.md) · [UML Blueprint](architecture/uml/README.md)

This guide documents Tessera's as-built v0.6 architecture, UML diagrams, storage schema, Python/CLI/MCP interfaces, and adapter extension contract.

> [!NOTE]
> All Mermaid diagrams below render natively on GitHub. For deeper edge-case invariants (`EC-01`–`EC-15`), see [architecture/uml/](architecture/uml/README.md).

## 1. Architecture & UML Diagrams

Dependencies flow strictly top-down. Lower layers never import from upper layers, and provider adapters remain pure (request building and response parsing only, with zero direct database or filesystem I/O).

### 1.1 Component & Layer Diagram

```mermaid
flowchart TB
    subgraph Interface["1. Interface Layer"]
        PY["Python API (tessera.api.Tessera)"]
        CLI["CLI (tessera.cli)"]
        MCP["Read-Only MCP Server (tessera.mcp.server)"]
        DM["DATA_MAP.md Generator (tessera.catalog.datamap)"]
    end

    subgraph Orchestration["2. Orchestration Layer"]
        SUB["Subscriptions TOML (tessera.ingest.subscriptions)"]
        ING["Ingest Pipeline (tessera.ingest.pipeline)"]
        CONS["Consolidation Engine (tessera.consolidate.engine)"]
        ADOPT["EODHD Offline Adoption (tessera.consolidate.eodhd_adopt)"]
        TIER["Tiering Manager (tessera.storage.tiering)"]
        SNAP["Snapshot Manager (tessera.storage.snapshot)"]
    end

    subgraph QueryAndCatalog["3. Discovery & Unified Read Layer"]
        CAT["Legacy Scanner & Overlap Detector (tessera.catalog.scanner)"]
        READ["Unified Reader & DuckDB Streaming (tessera.storage.query)"]
    end

    subgraph Adapters["4. Provider Adapters (Pure Protocol)"]
        REG["Adapter Protocol & Registry (tessera.adapters.base)"]
        PROV["EODHD · ECB · FRED · Fed · Cboe · Massive · SEC EDGAR · Nasdaq Splits · Tiingo"]
    end

    subgraph Storage["5. Storage & Evidence Layer"]
        DB["SQLite WAL + FTS5 (tessera.storage.db.CatalogDB)"]
        PQ["Canonical Cold Parquet (tessera.storage.parquet)"]
        RCPT["Gzip Receipt Store (tessera.ingest.receipts)"]
        HTTP["Retry & Secret-Redacting Transport (tessera.ingest.transport)"]
    end

    subgraph Foundation["6. Foundation Layer (Zero I/O)"]
        MOD["Models, Arrow Schemas & Decimal Ratios (tessera.models)"]
        CAL["Exchange Calendars (tessera.calendars)"]
        CFG["Config, .env Loader & Mount Probes (tessera.config, tessera.errors)"]
    end

    CLI --> PY
    MCP --> PY
    PY --> ING
    PY --> CONS
    PY --> ADOPT
    PY --> TIER
    PY --> SNAP
    PY --> CAT
    PY --> READ
    PY --> DM

    ING --> SUB
    ING --> REG
    ING --> HTTP
    ING --> RCPT
    ING --> DB
    ADOPT --> ING
    CONS --> DB
    CONS --> PQ
    TIER --> DB
    TIER --> PQ
    TIER --> READ
    SNAP --> READ
    SNAP --> PQ
    READ --> DB
    READ --> PQ
    CAT --> DB
    REG --> PROV
```

### 1.2 SQLite Catalog & Storage ER Diagram

All metadata, warm tables, provenance receipts, quarantine rows, quota counters, and snapshot manifests reside in one SQLite WAL database (`catalog.sqlite`). Cold Parquet files are never backed by a persistent `.duckdb` file; every Parquet read opens and closes an ephemeral `:memory:` DuckDB connection pinned to UTC.

```mermaid
erDiagram
    datasets ||--o{ partition_locations : "has tiers/partitions"
    datasets ||--o{ daily_bars_warm : "warm daily bars"
    datasets ||--o{ series_observations_warm : "warm macro/fx/index"
    datasets ||--o{ corporate_actions : "splits & dividends"
    datasets ||--o{ fundamentals_warm : "SEC companyfacts"
    datasets ||--o{ listings_warm : "ticker universe"
    datasets ||--o{ data_changes : "audited corrections"
    receipts ||--o{ daily_bars_warm : "provenance"
    receipts ||--o{ series_observations_warm : "provenance"
    receipts ||--o{ corporate_actions : "provenance"
    receipts ||--o{ fundamentals_warm : "provenance"
    receipts ||--o{ listings_warm : "provenance"
    receipts ||--o{ quarantine_rows : "rejected rows"

    datasets {
        TEXT dataset_id PK
        TEXT source
        TEXT symbol
        TEXT asset_class
        TEXT model
        TEXT interval
        TEXT basis
        TEXT calendar
        TEXT storage_tier
        TEXT first_date
        TEXT last_date
        INTEGER row_count
        INTEGER pin_warm
    }

    partition_locations {
        INTEGER id PK
        TEXT dataset_id FK
        TEXT tier
        TEXT partition_key
        TEXT file_path
        TEXT file_sha256
        TEXT min_date
        TEXT max_date
        INTEGER row_count
        TEXT status
    }

    receipts {
        TEXT receipt_id PK
        TEXT source
        TEXT endpoint
        TEXT request_key
        TEXT captured_at
        INTEGER http_status
        TEXT sha256
        INTEGER body_bytes
        TEXT file_path
        TEXT parse_status
    }

    data_changes {
        INTEGER change_id PK
        TEXT dataset_id FK
        TEXT record_key
        TEXT change_type
        TEXT field_name
        TEXT old_value
        TEXT new_value
        TEXT old_receipt_id
        TEXT new_receipt_id
        TEXT reason
    }

    quarantine_rows {
        INTEGER quarantine_id PK
        TEXT receipt_id FK
        TEXT dataset_id
        INTEGER row_index
        TEXT reason
        TEXT raw_snippet
    }

    quota_usage {
        INTEGER id PK
        TEXT source
        TEXT quota_day
        TEXT recorded_at
        INTEGER units
        TEXT kind
    }

    snapshots {
        TEXT name PK
        TEXT dataset_id
        TEXT basis
        TEXT file_path
        TEXT sha256
        INTEGER row_count
        TEXT manifest_json
    }

    external_roots {
        TEXT root_id PK
        TEXT path
        TEXT kind
        TEXT mapping_json
        TEXT status
    }
```

### 1.3 Key Sequence Diagrams

#### Ingestion, Validation, Quarantine & Audit

```mermaid
sequenceDiagram
    actor Caller as CLI / Python
    participant Pipe as IngestPipeline
    participant DB as CatalogDB (SQLite WAL)
    participant Adp as Adapter
    participant Http as HttpTransport
    participant Rcpt as ReceiptStore (.gz)

    Caller->>Pipe: run_subscriptions(source_filter)
    Pipe->>DB: check same-day dedup & reserve_quota()
    Pipe->>Adp: build_requests(FetchSpec)
    Pipe->>Http: send(HttpRequest)
    Http-->>Pipe: raw_body + status_code
    Pipe->>Adp: parse(req, raw_body, meta)
    Adp-->>Pipe: ParseResult(records, quarantined)
    Pipe->>Rcpt: save(raw_body -> .gz + SHA-256)
    Pipe->>DB: record_receipt() + record_quarantine_rows()
    Pipe->>DB: upsert_*() + log diffs to data_changes
    Pipe-->>Caller: RunSummary
```

#### Unified Cold + Warm Read & MCP Query

```mermaid
sequenceDiagram
    actor Agent as AI Agent / Caller
    participant MCP as TesseraMcpTools
    participant API as Tessera
    participant DB as CatalogDB
    participant Duck as DuckDB (:memory:)

    Agent->>MCP: tessera_read(dataset_id, basis="split_only", tail=True)
    MCP->>API: read(dataset_id, basis=SPLIT_ONLY)
    API->>DB: get_dataset() + get_partitions(COLD_PARQUET)
    alt Has overlapping cold Parquet partitions
        API->>Duck: query_parquet(files, dataset_id filter if shared)
        Duck-->>API: Cold Arrow Table
    end
    API->>DB: read warm table (warm wins on overlap)
    API->>DB: get_corporate_actions(source, symbol)
    API-->>MCP: ReadResult (merged + exact Decimal split math)
    MCP-->>Agent: Bounded JSON payload (<= 2,000 rows)
```

#### Two-Stage Legacy Consolidation & Safe Retirement

```mermaid
sequenceDiagram
    actor Owner as Owner / CLI
    participant Eng as ConsolidationEngine
    participant Duck as DuckDB (:memory:)
    participant PQ as Canonical Parquet
    participant DB as CatalogDB

    Owner->>Eng: consolidate(dataset_ids, natural_key, dry_run=True)
    loop Per (year, month) or year bucket
        Eng->>Duck: read_parquet(hive_partitioning=auto) + ROW_NUMBER() dedup
        Duck-->>Eng: exact duplicates + value conflict samples
    end
    Eng-->>Owner: ConsolidationReport (zero disk writes)

    Owner->>Eng: consolidate(..., dry_run=False)
    loop Per bucket
        Eng->>PQ: write_parquet_atomic(ZSTD, sorted)
        Eng->>Duck: readback COUNT(*) + MIN/MAX(date)
    end
    Eng->>DB: upsert canonical dataset + cold partitions
    Eng->>PQ: write retirement-manifest.json (deleted=false)

    Owner->>Eng: retire_from_manifest(manifest, confirm_delete=True)
    Eng->>PQ: re-hash every canonical output SHA-256
    alt All digests match
        Eng->>Eng: unlink superseded legacy files & set deleted=true
    else Any mismatch or missing output
        Eng-->>Owner: StorageError (legacy files untouched)
    end
```

### 1.4 Dataset Storage-Tier Lifecycle

```mermaid
stateDiagram-v2
    [*] --> external_readonly: register_legacy()
    [*] --> warm_db: ingest_raw_response()
    external_readonly --> cold_parquet: consolidate(dry_run=False)
    warm_db --> hybrid: archive_cold() moves completed years
    hybrid --> cold_parquet: all warm rows aged & verified
    cold_parquet --> hybrid: new daily bar ingested into warm_db
```

---

## 2. Repository & Module Map

| Package / Module | Responsibility |
|---|---|
| `tessera/__init__.py` | Top-level exports (`Tessera`, `init_home`, `AssetClass`, `DataModel`, `Interval`, `PriceBasis`, `__version__`) |
| `tessera/api.py` | Public `Tessera` facade uniting catalog, ingest, reads, tiering, snapshots, consolidation, and `doctor()` |
| `tessera/cli.py` | Thin `argparse` CLI (`tessera`) delegating directly to `Tessera` and `tessera.mcp.server` |
| `tessera/mcp/server.py` | Read-only MCP 2.x server (`MCPServer`, `TesseraMcpTools`, `tessera-mcp`) |
| `tessera/config.py` | `TesseraConfig`, `init_home`, `load_config`, `.env` / `env_file` loader, `SecretRedactor`, bounded daemon-thread `probe_path_accessible` |
| `tessera/errors.py` | Typed error hierarchy rooted at `TesseraError` |
| `tessera/models/` | Domain enums & dataclasses (`types.py`), Arrow schemas & exact `normalize_decimal` (`schemas.py`), exact rational `Ratio` & `apply_split_adjustments` (`ratios.py`) |
| `tessera/calendars/` | Pre-generated `sessions.json` and zero-pandas `CalendarRegistry` (`XNYS`, `XETR`) |
| `tessera/storage/db.py` | SQLite WAL + FTS5 `CatalogDB` (catalog, warm tables, receipts, quarantine, change audit, quota ledger, snapshots) |
| `tessera/storage/parquet.py` | Canonical Hive path builder and atomic ZSTD Parquet writer (`write_parquet_atomic`) |
| `tessera/storage/query.py` | Ephemeral `:memory:` DuckDB `query_parquet`, `stream_parquet`, and unified `read_dataset` (supports single-symbol and shared multi-symbol Cold Parquet) |
| `tessera/storage/tiering.py` | Verified Warm DB → Cold Parquet archival (`TieringManager`) |
| `tessera/storage/snapshot.py` | Immutable SHA-256-verified backtest snapshots (`SnapshotManager`) |
| `tessera/ingest/` | `ReceiptStore`, `HttpTransport`, `validate.py`, `subscriptions.py`, and `IngestPipeline` |
| `tessera/adapters/` | `Adapter` protocol + `AdapterRegistry` (`base.py`) and 8 provider families (`eodhd`, `ecb`, `fred_fed`, `cboe`, `massive`, `sec_edgar`, `nasdaq_splits`, `tiingo`) |
| `tessera/catalog/` | `register_legacy_root` (`os.walk` + Hive fast path), `detect_overlaps`, and grouped `DATA_MAP.md` generator (`datamap.py`) |
| `tessera/consolidate/` | Bucketed `:memory:` DuckDB `ConsolidationEngine` (`engine.py`) and offline `.json.gz` EODHD adoption (`eodhd_adopt.py`) |

---

## 3. Python API Reference (`tessera.api.Tessera`)

### Lifecycle & Diagnostics

| Method | Signature | Description |
|---|---|---|
| `Tessera.init` | `(home=None, *, archive_root=None, archive_after_days=90) -> Tessera` | Create `config.toml`, `subscriptions.toml`, directories, and `DATA_MAP.md`, then open |
| `Tessera.open` | `(home=None, *, adapters=None, http_transport=None) -> Tessera` | Load config (and `.env`/`env_file`), register secrets into `SecretRedactor`, and open SQLite WAL |
| `where` | `() -> dict[str, Any]` | Return resolved paths, dataset count, and external roots |
| `doctor` | `() -> dict[str, Any]` | Probe archive mount, check SQLite WAL & `PRAGMA quick_check`, count quarantine rows, report boolean credential flags |
| `write_data_map` | `() -> Path` | Atomically regenerate `DATA_MAP.md` (auto-groups when >100 datasets or >25 overlap groups) |

### Discovery, Reads & Audit

| Method | Signature | Description |
|---|---|---|
| `find` | `(query="", *, source=None, model=None, interval=None, asset_class=None, limit=100) -> list[Dataset]` | Search catalog via FTS5 trigram index (or `LIKE` for <3 chars) plus typed filters |
| `read` | `(dataset_id, *, start=None, end=None, basis=PriceBasis.RAW, require_coverage=False, reference_date=None) -> ReadResult` | Unified Cold+Warm read for `daily_bars`, `series_observations`, `corporate_actions`, `fundamentals`, `listings` |
| `stream_files` | `(files, *, columns=None, date_col=None, start=None, end=None, symbol=None, symbol_col=None, batch_size=8192) -> Iterator[pa.RecordBatch]` | Bounded DuckDB Arrow batch streaming over Parquet files |
| `changes` | `(dataset_id) -> list[DataChange]` | Return audited provider corrections and corporate-action deltas |

### Subscriptions, Ingestion, Tiering & Snapshots

| Method | Signature | Description |
|---|---|---|
| `subs_list` | `() -> list[Subscription]` | Read `subscriptions.toml` |
| `subs_add` | `(*, source, symbol, model=DAILY_BARS, interval=D1, asset_class=EQUITY, calendar=None, history_start=None, lookback_days=None, pin_warm=False)` | Add or update an active subscription |
| `subs_pause` / `subs_resume` / `subs_remove` | `(source, symbol, model, *, interval=D1) -> bool` | Transition subscription status (`paused`, `active`, `retired`) |
| `run` | `(*, source_filter=None, archive=False, now_utc=None) -> RunSummary` | Execute active subscriptions with quota checks, same-day dedup, and per-subscription error isolation |
| `archive_cold` | `(*, after_days=None, limit=None, today=None) -> TieringReport` | Archive eligible completed years from SQLite to verified Cold Parquet |
| `freeze_snapshot` | `(name, *, dataset_id, start=None, end=None, basis=SPLIT_ONLY, require_coverage=True) -> FrozenSnapshot` | Materialize an immutable Parquet snapshot with SHA-256 manifest |
| `load_snapshot` | `(name) -> tuple[pa.Table, dict[str, Any]]` | Re-verify SHA-256 and load a frozen snapshot |

### Legacy Onboarding, Consolidation & Adoption

| Method | Signature | Description |
|---|---|---|
| `register_legacy` | `(path, *, kind="parquet_dir", source=None, model=DAILY_BARS, interval=D1, asset_class=EQUITY, basis=RAW, symbol_col=None, date_col=None) -> ScanReport` | Read-only inventory of a Parquet directory or SQLite DB |
| `overlaps` | `() -> list[OverlapGroup]` | Detect identical `(symbol, model, interval, asset_class)` across multiple sources |
| `consolidate` | `(*, dataset_ids, target_source, natural_key, value_cols, date_col, dry_run=True) -> ConsolidationReport` | Bucketed DuckDB deduplication with conflict reporting, readback verification, and retirement manifest |
| `retire_legacy` | `(manifest_path, *, confirm_delete=False) -> RetireReport` | Verify canonical SHA-256 digests and (only when `confirm_delete=True`) delete superseded legacy files |
| `adopt_eodhd_receipts` | `(items) -> AdoptReport` | Idempotent offline adoption of raw or `{"body", "metadata"}` gzipped EODHD receipts |

### Error Hierarchy (`tessera.errors`)

- `TesseraError` (base)
  - `ConfigError` — missing or malformed `config.toml` / home
  - `AuthError` — missing or rejected API credentials
  - `QuotaExceededError` — daily or per-minute budget exhausted (carries `source` and optional `retry_after_s`)
  - `ProviderError` — upstream HTTP 4xx/5xx or transport failure
  - `ValidationError` — invalid symbol, date, decimal, split ratio, or unsupported model
  - `DatasetNotFoundError` — unknown `dataset_id`
  - `IncompleteCoverageError` — missing exchange sessions when `require_coverage=True`
  - `ArchiveOfflineError` — unmounted or TCC-blocked `archive_root` / external root
  - `StorageError` — Parquet readback mismatch, corrupted snapshot digest, or SQLite I/O error
  - `AdapterError` — unknown adapter or plugin registration failure

---

## 4. CLI & MCP Reference

### CLI Commands (`tessera [--home DIR] [--version] <cmd>`)

| Command | Key Options | Purpose |
|---|---|---|
| `init` | `--archive-root`, `--archive-after-days` | Initialize data home |
| `where` | `--json` | Show paths, dataset count, external roots |
| `doctor` | `--json` | Run mount, SQLite integrity, quarantine, and boolean credential checks |
| `data-map` | `--json` | Regenerate `DATA_MAP.md` |
| `find [query]` | `--source`, `--model`, `--interval`, `--asset-class`, `--limit`, `--json` | Search catalog |
| `read <dataset_id>` | `--start`, `--end`, `--basis`, `--require-coverage`, `--json` | Read unified Cold+Warm data |
| `changes <dataset_id>` | `--json` | List audited corrections |
| `subs list\|add\|pause\|resume\|remove` | `--model`, `--interval`, `--asset-class`, `--calendar`, `--history-start`, `--pin-warm` | Manage `subscriptions.toml` |
| `run` | `--source`, `--archive`, `--json` | Run active subscriptions |
| `archive` | `--after-days`, `--limit`, `--json` | Tier warm years to Cold Parquet |
| `register-legacy <path>` | `--kind`, `--source`, `--model`, `--interval`, `--asset-class`, `--symbol-col`, `--date-col`, `--json` | Inventory external Parquet/SQLite store read-only |
| `overlaps` | `--json` | List overlapping multi-source groups |
| `consolidate` | `--datasets`, `--target-source`, `--key`, `--value-cols`, `--date-col`, `--apply`, `--json` | Deduplicate into canonical Parquet (dry-run by default) |
| `retire <manifest>` | `--confirm-delete`, `--json` | Verify canonical SHA-256 and retire legacy files |
| `mcp` | `--transport stdio\|streamable-http` | Start the read-only MCP server (alias: `tessera-mcp`) |

### MCP Tools & Resource (`tessera-mcp`)

Every tool sets `ToolAnnotations(readOnlyHint=True, destructiveHint=False, idempotentHint=True, openWorldHint=False)`, opens a short-lived SQLite WAL connection per call, and routes all logging to `stderr` so `stdout` stays clean JSON-RPC.

| Tool / Resource | Parameters | Hard Cap | Returns |
|---|---|---|---|
| Resource `tessera://data-map` | — | — | `DATA_MAP.md` (`text/markdown`) |
| `tessera_data_map` | — | — | `DATA_MAP.md` text |
| `tessera_where` | — | — | Paths, dataset count, external roots |
| `tessera_doctor` | — | — | Mount status, SQLite WAL & integrity, boolean keys |
| `tessera_find` | `query`, `source`, `model`, `interval`, `asset_class`, `limit` | `200` | Matching dataset summaries |
| `tessera_describe` | `dataset_id` | 25 partition samples | Full dataset metadata, partition count, audit count |
| `tessera_read` | `dataset_id`, `start`, `end`, `basis`, `require_coverage`, `limit`, `tail` | `2,000` rows | Unified rows, tiers read, applied splits, missing sessions |
| `tessera_query_parquet` | `dataset_id`, `start`, `end`, `columns`, `limit` | `1,000` rows | Bounded DuckDB slice over `option_chains` / `intraday_bars` |
| `tessera_changes` | `dataset_id`, `limit` | `500` | Audited provider corrections & receipts |
| `tessera_overlaps` | `limit` | `200` | Multi-source overlap groups |

---

## 5. Writing a Custom Provider Adapter

Adapters implement the structural `Adapter` protocol in `src/tessera/adapters/base.py`:

```python
from tessera.adapters.base import (
    Capability, FetchSpec, HttpRequest, ParseResult, RateLimit, ResponseMeta,
)
from tessera.models import AssetClass, DataModel, Interval, PriceBasis


class MyProviderAdapter:
    name = "my_provider"
    credential_env = "MY_PROVIDER_API_KEY"  # or None for public sources
    capabilities = (
        Capability(
            model=DataModel.SERIES_OBSERVATIONS,
            interval=Interval.D1,
            asset_classes=(AssetClass.MACRO,),
            default_basis=PriceBasis.NONE,
        ),
    )
    rate_limits = RateLimit(units_per_day=1000, requests_per_minute=30, quota_reset_tz="UTC")

    def build_requests(self, spec: FetchSpec) -> list[HttpRequest]:
        return [
            HttpRequest(
                method="GET",
                url=f"https://api.example.com/v1/series/{spec.symbol}",
                endpoint="series",
                auth_header_only=True,
            )
        ]

    def parse(self, request: HttpRequest, raw_body: bytes, meta: ResponseMeta) -> ParseResult:
        # Parse raw_body into canonical dicts matching SERIES_OBSERVATIONS_SCHEMA
        # Divert invalid rows to ParseResult.quarantined instead of raising
        return ParseResult(records=[], quarantined=[])
```

Register your adapter either programmatically via `app.adapters.register(MyProviderAdapter())` or automatically by declaring an entry point in your package's `pyproject.toml`:

```toml
[project.entry-points."tessera.adapters"]
my_provider = "my_pkg.adapter:MyProviderAdapter"
```

---

## 6. Development & Verification

```bash
# Install dev dependencies (pytest, mypy, ruff)
uv sync

# Lint, format, strict type-check, and run the full test suite
uv run ruff check src tests
uv run mypy src
uv run pytest -v

# Build wheel & source distribution
uv build
```

All tests use synthetic fixtures and `httpx.MockTransport` with zero live network dependencies and complete in under one second. Detailed edge-case invariants (`EC-01` through `EC-15`) live in [architecture/uml/05-edge-cases-and-invariants.md](architecture/uml/05-edge-cases-and-invariants.md).
