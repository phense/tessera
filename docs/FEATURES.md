# Tessera v0.6 Feature Reference

[Docs Home](README.md) · [User Guide](USER_GUIDE.md) · [Developer Guide](DEVELOPER_GUIDE.md) · **Features** · [UML Blueprint](architecture/uml/README.md)

This document describes the capabilities implemented in Tessera v0.6 (`tessera-data`), grouped by functional area. Architectural invariants (`EC-01` through `EC-13`) are specified in [architecture/uml/05-edge-cases-and-invariants.md](architecture/uml/05-edge-cases-and-invariants.md).

## 1. Storage, Tiering & Reproducibility

### Single-Catalog Warm Storage (SQLite WAL + FTS5)
Tessera stores all metadata, subscriptions state, receipts, change audits, quarantine records, daily quota ledgers, and warm daily bars in one SQLite database (`catalog.sqlite`) configured with Write-Ahead Logging and foreign keys enabled. An integrated FTS5 full-text index powers instant keyword and symbol lookups across all managed and external datasets without scanning directories on disk.

### Verified Warm-to-Cold Parquet Tiering
Completed calendar years of daily bars automatically move from warm SQLite tables into Hive-partitioned cold Parquet files (`year=YYYY/part.parquet`) under the configured archive root after a configurable retention window (default 75 days). Every partition write uses atomic temporary files, probes external storage accessibility first so an unmounted drive never triggers data loss, and verifies row counts and content fingerprints via readback before pruning rows from SQLite.

### Ephemeral In-Memory DuckDB Query Engine
All analytical reads across cold Parquet partitions, bounded streaming scans, and large-scale deduplication execute inside short-lived `:memory:` DuckDB connections pinned to UTC. Tessera never creates persistent `.duckdb` database files on disk, eliminating single-writer file-lock contention between concurrent Python scripts, scheduled updates, and interactive notebooks.

### Unified Transparent Cold + Warm Reads
Callers read any dataset through a single `read()` call with an optional date window and price basis (`raw`, `split_only`, or `provider_adjusted`). Tessera automatically merges matching cold Parquet partitions with warm SQLite rows, prioritizes warm rows when a boundary session exists in both tiers, validates session coverage against exchange calendars when requested, and returns a PyArrow table along with provenance metadata.

### Bounded Parquet Streaming
High-volume intraday bar and option chain archives can be read via `stream_files()`, which yields bounded PyArrow `RecordBatch` chunks (default 8,192 rows) with optional column projection, date bounds, and symbol filters pushed directly into DuckDB. Downstream backtests process tens of millions of rows with predictable, constant memory usage.

### Immutable Frozen Backtest Snapshots
Before running a publication-grade backtest, users can freeze one or more datasets into a named snapshot (`freeze_snapshot()`). Each snapshot materializes the exact adjusted or raw PyArrow table to a standalone Parquet file with a JSON manifest recording SHA-256 digest, row count, date bounds, and applied splits. Subsequent `load_snapshot()` calls re-verify the SHA-256 digest and fail loudly if the artifact was modified or corrupted, isolating experiments from future provider restatements.

## 2. Acquisition, Validation & Provenance

### Eight Provider Adapter Families
Tessera ships with declarative adapters for EODHD, ECB SDMX, FRED, Federal Reserve H.10, Cboe, Massive.com, SEC EDGAR, Nasdaq Splits, and Tiingo. Each adapter implements a narrow protocol (`plan_requests` and `parse`) that pins stable response formats, enforces provider-specific conventions such as exact `UNIT_MULT` decimal scaling and NY trading-session timestamp conversion, and isolates network transport from parsing.

### Receipt-Backed Provenance & Multi-Member Gzip Decoding
Every raw HTTP response is stored unmodified as a compressed `.gz` receipt addressed by content hash and linked to the rows it produced. Decompression handles standard and multi-member gzip streams cleanly, while secret redaction scrubs configured API tokens before any URL, header, or error message is logged or persisted.

### Schema Validation & Row-Level Quarantine
Incoming records pass strict structural and numeric checks that reject NaN/Inf floats, negative prices, inverted OHLC ranges, all-zero phantom bars, and invalid split ratios (`0`, negative, non-finite, or boolean inputs). Invalid rows are diverted to the `quarantine_rows` table with their source receipt and reason string so valid rows in the same batch are still committed without silently corrupting time series.

### Compact Change Audit Trail
When a provider restates a previously stored daily bar, Tessera overwrites the current row in place and records a compact `data_changes` audit entry capturing the dataset, session, old and new values, and old and new receipt IDs. Users can inspect every historical correction without paying the storage and query overhead of full bitemporal snapshots.

### Exact Rational Split Adjustment
Corporate-action split ratios are parsed and stored as reduced exact rational fractions (`numerator`/`denominator`) using `Decimal` arithmetic rather than lossy floating-point factors. Split adjustments apply cumulatively on demand (`PriceBasis.SPLIT_ONLY`), respect explicit `reference_date` cutoffs to prevent look-ahead bias, and honor per-provider `volume_already_split_adjusted` flags so pre-adjusted volumes (such as EODHD equity bars) are never double-adjusted.

### Exchange Calendars & Gap Detection
Built-in exchange session calendars (including `XNYS` and `XETR` holiday and early-close schedules) determine the latest completed trading session across UTC and daylight-saving transitions. Both incremental scheduling and `read(..., require_coverage=True)` use these calendars to identify genuine missing sessions without raising false positives on market holidays.

### Quota Ledger & Same-Day Deduplication
A SQLite-backed quota tracker enforces per-provider daily and per-minute budgets, reconciles local counts against provider-reported usage headers without undercounting, and deduplicates repeat requests on the same trading day using stable request keys. Empty-but-valid provider responses (such as no new splits on a quiet day) are marked settled so scheduled runs do not hammer endpoints redundantly.

### Subscription Scheduling & Configuration
Ongoing data feeds are declared in a human-editable `subscriptions.toml` file supporting `active`, `paused`, and `retired` lifecycle states, per-symbol history start dates, lookback windows, and optional warm pinning. Running `tessera run` refreshes only active subscriptions whose datasets lag behind the latest completed exchange session.

## 3. Discovery, Legacy Onboarding & Consolidation

### Sub-10ms Catalog Discovery & Generated `DATA_MAP.md`
Users and AI agents locate data through `find()` (backed by SQLite FTS5 and structured filters on symbol, asset class, data model, and interval) or by reading the auto-generated `DATA_MAP.md` overview in the Tessera home directory. Asset classes (`equity`, `etf`, `cash_index`, `future`, `option`, `fx`, `macro`, `fundamental`) are part of the canonical dataset identity so cash indexes, ETFs, futures, and options with the same ticker never collide.

### Read-Only Legacy Archive Registration (Hive & SQLite)
Existing Parquet directory trees and legacy SQLite databases are onboarded read-only via `register_legacy()`. When Parquet files follow Hive directory partitioning (such as `date=YYYY-MM-DD/symbol=SPX/*.parquet`), the scanner reads only Parquet footers and directory metadata to inventory thousands of files in under a second. If an external drive is offline, the root is marked offline without deleting previously cataloged metadata.

### Overlap Detection & DuckDB Deduplication
`overlaps()` automatically groups datasets sharing the same `(symbol, model, interval, asset_class)` across multiple sources or legacy folders. `consolidate()` uses `:memory:` DuckDB with configurable source priority and natural keys to compute exact duplicates versus genuine value conflicts in a non-destructive `dry_run=True` mode first, then writes canonical, self-contained Parquet partitions and verifies readback on `dry_run=False`.

### Safe Two-Step Legacy Retirement
Applying a consolidation never deletes legacy files automatically. Instead, it writes a retirement manifest recording each canonical output file's SHA-256 digest alongside the superseded legacy paths. Running `retire_legacy(manifest, confirm_delete=True)` re-hashes every canonical output file before removing a single legacy file and aborts immediately if any canonical artifact is missing or tampered with.

### Offline EODHD Receipt Adoption
Existing local archives of gzipped EODHD JSON responses — both raw API arrays and metadata-wrapped `{"body", "metadata"}` receipt envelopes — can be adopted into Tessera via `adopt_eodhd_receipts()` with zero network calls. Adoption is fully idempotent via content-hash deduplication, runs the same validation and quarantine pipeline as live fetches, and makes adopted history immediately available for split adjustment, cold tiering, and frozen snapshots.

## 4. AI Agent Integration & Operations

### Read-Only MCP Server (`tessera-mcp`)
Tessera ships a Model Context Protocol (MCP 2.x) server exposed via `tessera-mcp` and `tessera mcp` over `stdio` or `streamable-http`. It provides nine strictly read-only tools (`tessera_data_map`, `tessera_where`, `tessera_doctor`, `tessera_find`, `tessera_describe`, `tessera_read`, `tessera_query_parquet`, `tessera_changes`, `tessera_overlaps`) and the `tessera://data-map` resource, all annotated with `readOnlyHint=true`, hard row limits, and `stderr`-only logging so AI assistants can inspect catalogs of tens of thousands of datasets and hundreds of millions of Parquet rows without blowing context limits or mutating state.

### Health Diagnostics (`tessera doctor`) & `.env` Resolution
`doctor()` checks external archive mount accessibility via bounded daemon-thread probes, verifies SQLite WAL mode and `PRAGMA quick_check` integrity, counts quarantined rows, and reports API key presence strictly as booleans without printing secret values. `load_config()` automatically loads `<TESSERA_HOME>/.env` and an optional `env_file` path from `config.toml` via `setdefault` so explicit shell environment variables always take precedence and loaded secrets are registered with `SecretRedactor`.
