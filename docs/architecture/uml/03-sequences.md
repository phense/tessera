# 03 — Core Behavioral Sequences

## Sequence 1: Daily Subscription Ingest (with 14-Day Lookback & Change Audit)

```mermaid
sequenceDiagram
    actor User as Scheduler / CLI
    participant Run as SubscriptionRunner
    participant Sub as subscriptions.toml
    participant DB as WarmDB (SQLite WAL)
    participant Quota as QuotaLedger
    participant Adp as Adapter
    participant HTTP as HttpTransport
    participant Rcpt as ReceiptStore

    User->>Run: tessera run
    Run->>Sub: load active subscriptions
    loop for each due subscription
        Run->>DB: check coverage & last_date
        Note over Run: Request missing tail + lookback_days (default 14) — skip if fetched today
        Run->>Adp: build_requests(FetchSpec)
        Adp-->>Run: list[HttpRequest]

        loop for each HttpRequest
            Run->>Quota: reserve(source, cost_units) [BEGIN IMMEDIATE]
            alt quota exceeded or cooldown active
                Quota-->>Run: QuotaDeferred(retry_after)
                Note over Run: Record deferred status — continue other sources
            else granted
                Quota-->>Run: Grant
                Run->>HTTP: send(request, injected_auth_header)
                HTTP-->>Run: RawResponse(status, headers, bytes)
                Run->>Rcpt: write_atomic_gz(bytes) -> sha256, path
                Run->>Adp: parse(request, bytes, meta)
                Adp-->>Run: ParseResult(records, quarantined, empty_confirmed)

                Run->>DB: BEGIN IMMEDIATE
                Run->>DB: INSERT receipts (sha256, parse_status)
                opt quarantined rows present
                    Run->>DB: INSERT quarantine_rows
                end
                alt empty_confirmed
                    Note over DB: Recorded as empty — not retried endlessly
                else records present
                    Run->>DB: Compare existing warm rows for keys
                    opt any value changed vs existing row
                        Run->>DB: INSERT data_changes (old, new, old_rcpt, new_rcpt)
                    end
                    Run->>DB: UPSERT daily_bars_warm / corporate_actions / series
                    Run->>DB: UPDATE datasets (first_date, last_date, row_count) + FTS5
                end
                Run->>DB: COMMIT
            end
        end
    end
    Run->>User: RunSummary (fetched, updated, corrections, quarantined, deferred) + regenerate DATA_MAP.md
```

---

## Sequence 2: Unified Read (Warm DB + Cold Parquet + Split Adjustment & Coverage)

```mermaid
sequenceDiagram
    actor Caller as Script / Agent / CLI
    participant API as ReadAPI
    participant Cat as Catalog (SQLite)
    participant DB as WarmDB
    participant Duck as InMemoryDuckDB
    participant Cal as ExchangeCalendar
    participant Basis as SplitAdjuster

    Caller->>API: read(symbol, source, model, interval, start, end, basis="split_only", require_coverage=False)
    API->>Cat: resolve_dataset(...)
    alt ambiguous or unknown
        Cat-->>Caller: AmbiguousDataset / DatasetNotFound (with close FTS5 suggestions)
    end
    Cat-->>API: Dataset + active PartitionLocations

    par Read Warm DB rows in [start, end]
        API->>DB: SELECT rows WHERE dataset_id=? AND session BETWEEN start AND end
        DB-->>API: warm_table (Arrow)
    and Read Cold Parquet partitions overlapping [start, end]
        opt cold partitions exist
            API->>API: verify archive_root mounted & readable (bounded timeout)
            API->>Duck: SELECT * FROM read_parquet(files) WHERE symbol=? AND session BETWEEN start AND end
            Duck-->>API: cold_table (Arrow)
        end
    end

    API->>API: Merge warm + cold (warm wins on overlap, verify identical or surface conflict)
    API->>DB: UPDATE datasets SET last_accessed_at = now

    opt basis == "split_only"
        API->>DB: SELECT corporate_actions (splits) for dataset up to end
        API->>Basis: apply_splits(table, splits, volume_split_adjusted)
        Note over Basis: Exact Decimal ratios — never double-adjust already split-adjusted volume
        Basis-->>API: adjusted_table + list[AppliedSplit]
    end

    opt calendar configured
        API->>Cal: expected_sessions(calendar, start, end)
        Cal-->>API: missing_sessions
        alt require_coverage and missing_sessions non-empty
            API-->>Caller: IncompleteCoverageError(missing_sessions)
        end
    end

    API-->>Caller: ReadResult(table, applied_splits, missing_sessions, tiers_read, receipt_ids)
```

---

## Sequence 3: Automatic Tiering (Warm DB → Cold Parquet Archive)

```mermaid
sequenceDiagram
    actor Op as CLI / Scheduled Run
    participant Tier as TieringManager
    participant DB as WarmDB (SQLite)
    participant PQ as ParquetArchive
    participant Duck as InMemoryDuckDB

    Op->>Tier: archive_cold(after_days=90, limit=32)
    Tier->>DB: Find eligible warm partitions
    Note over Tier: Eligible if pin_warm == 0, completed year or idle > after_days, not backfilling

    loop for each eligible (dataset_id, year) up to limit
        Tier->>DB: Read all rows for (dataset_id, year)
        Tier->>PQ: Write to temp file (.tmp.parquet) in archive_root
        Tier->>Duck: Verify readback (row_count, min/max session, checksum of sorted values)
        alt verification fails or archive_root offline
            Tier->>PQ: unlink temp file (if created)
            Note over Tier: Warm DB stays untouched — zero data loss!
        else verification passes
            Tier->>PQ: os.replace(tmp -> final canonical path)
            Tier->>DB: BEGIN IMMEDIATE
            Tier->>DB: UPSERT partition_locations (tier=cold_parquet, sha256, row_count)
            Tier->>DB: DELETE FROM daily_bars_warm WHERE dataset_id=? AND session in year
            Tier->>DB: INSERT data_changes (change_type='archive_move')
            Tier->>DB: UPDATE datasets (storage_tier)
            Tier->>DB: COMMIT
        end
    end
    Tier-->>Op: TieringReport(moved, skipped, errors)
```

---

## Sequence 4: Two-Stage Legacy Consolidation & Deduplication

```mermaid
sequenceDiagram
    actor Owner as Owner / CLI
    participant Cat as CatalogScanner
    participant Cons as ConsolidationEngine
    participant Duck as InMemoryDuckDB
    participant Ext as Legacy Stores (Parquet / SQLite / PG)
    participant PQ as Canonical Parquet Archive
    participant DB as Catalog (SQLite)

    Note over Owner,DB: STAGE 1 — Read-only Discovery (non-destructive)
    Owner->>Cat: tessera register-legacy /path/to/store --kind parquet_dir|sqlite_db|postgres
    Cat->>Ext: bounded scan (schemas, symbol/date bounds, file hashes)
    Cat->>DB: store external_roots + external datasets/partitions
    Cat-->>Owner: InventoryReport + OverlapReport (shows duplicate namespaces & DBs) + DATA_MAP.md

    Note over Owner,DB: STAGE 2 — Controlled Consolidation & Deduplication
    Owner->>Cons: tessera consolidate --group options_spx_2min --priority "spx_wide,index_intraday" --dry-run
    Cons->>Duck: Scan all source partitions for group, align schemas
    Cons->>Duck: Group by natural key (symbol, ts/contract)
    Duck-->>Cons: Exact duplicates count + Value conflicts list (same key, differing prices)
    Cons-->>Owner: DryRunReport (input_rows, unique_rows, duplicates_removed, conflicts)

    Owner->>Cons: tessera consolidate --group options_spx_2min --apply
    Cons->>Duck: Deduplicate by priority rule -> write canonical .tmp.parquet partitions
    Cons->>Duck: Verify every unique input key exists in canonical output with expected value
    alt verification fails
        Cons->>PQ: remove temp files
        Cons-->>Owner: ConsolidationFailed (legacy untouched)
    else verification passes
        Cons->>PQ: atomic promote canonical Parquet files
        Cons->>DB: register canonical dataset + partition_locations + log conflicts
        Cons->>PQ: write retirement-manifests/<run_id>.json (lists legacy files now superseded)
        Cons-->>Owner: ConsolidationReport (verified=True, retirement_manifest_path)
    end

    Note over Owner,PQ: Legacy deletion is never automatic — user reviews manifest and confirms explicitly
```

---

## Sequence 5: Frozen Backtest Snapshot

```mermaid
sequenceDiagram
    actor User as Backtest Script / CLI
    participant Snap as SnapshotManager
    participant Read as ReadAPI
    participant PQ as SnapshotsDir
    participant DB as Catalog (SQLite)

    User->>Snap: freeze_snapshot(name="spx_regime_2026q4", queries=[...], basis="split_only")
    loop for each query
        Snap->>Read: read(..., require_coverage=True)
        Read-->>Snap: ReadResult(table, applied_splits, receipt_ids)
    end
    Snap->>PQ: Write immutable snapshots/<name>/data.parquet + manifest.json (SHA-256, splits, receipts)
    Snap->>DB: INSERT snapshots (name, sha256, row_count, manifest_path)
    Snap-->>User: FrozenSnapshot

    Note over User,DB: Later, even after provider corrections or DB->Parquet tiering:
    User->>Snap: load_snapshot("spx_regime_2026q4")
    Snap->>PQ: Verify SHA-256 of data.parquet against manifest.json
    Snap-->>User: Exact byte-identical Arrow table + manifest
```
