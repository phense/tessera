# 04 — State Machines

## 1. Dataset / Partition Storage Lifecycle

```mermaid
stateDiagram-v2
    [*] --> EXTERNAL_REGISTERED : tessera register-legacy (read-only)
    [*] --> WARM_DB : daily / macro adapter ingest
    [*] --> COLD_PARQUET : direct bulk ingest (minutes / options)

    state "Canonical Managed Data" as Managed {
        WARM_DB --> ARCHIVING : age > after_days & not pin_warm
        ARCHIVING --> COLD_PARQUET : Parquet write + readback verified + DB rows deleted
        ARCHIVING --> WARM_DB : write/verify failed (temp cleaned, DB untouched)

        COLD_PARQUET --> WARM_DB : explicit rewarm (pin_warm=true)
        COLD_PARQUET --> OFFLINE : archive_root unmounted / unreachable
        OFFLINE --> COLD_PARQUET : archive_root reachable again
    }

    state "Legacy Consolidation" as Legacy {
        EXTERNAL_REGISTERED --> CONSOLIDATING : tessera consolidate --apply
        CONSOLIDATING --> RETIREMENT_READY : canonical Parquet verified & manifest written
        CONSOLIDATING --> EXTERNAL_REGISTERED : verification failed (legacy untouched)
        RETIREMENT_READY --> RETIRED : explicit user-confirmed cleanup
    }

    RETIRED --> [*]
```

---

## 2. Subscription Lifecycle (`subscriptions.toml`)

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : tessera subs add (optional initial backfill)
    ACTIVE --> ACTIVE : scheduled tessera run (incremental + 14d lookback)
    ACTIVE --> PAUSED : tessera subs pause (temporarily skip daily fetch)
    PAUSED --> ACTIVE : tessera subs resume
    ACTIVE --> RETIRED : tessera subs remove (stops fetching; keeps stored history!)
    PAUSED --> RETIRED : tessera subs remove
    RETIRED --> ACTIVE : tessera subs add (reuses existing coverage; no redundant backfill)
```

---

## 3. Receipt & Ingestion Outcome Lifecycle

```mermaid
stateDiagram-v2
    [*] --> FETCHING : quota granted
    FETCHING --> DEFERRED : HTTP 429 / 5xx / timeout after bounded retries
    FETCHING --> RAW_SAVED : HTTP 200 & .gz + SHA-256 written atomically

    RAW_SAVED --> PARSED_OK : all rows valid
    RAW_SAVED --> PARSED_PARTIAL : valid rows kept + invalid rows quarantined
    RAW_SAVED --> PARSED_EMPTY : confirmed empty response (0 rows)
    RAW_SAVED --> PARSED_REJECTED : malformed payload / wrong media type / auth error

    PARSED_OK --> COMMITTED : upserted to DB/Parquet + change audit logged
    PARSED_PARTIAL --> COMMITTED : valid rows upserted + quarantine_rows persisted
    PARSED_EMPTY --> SETTLED_EMPTY : recorded in receipts (prevents daily retry loop)
    PARSED_REJECTED --> QUARANTINED : raw receipt retained for inspection; no data mutated
```

---

## 4. Instrument / Listing Lifecycle (Survivorship-Safe)

```mermaid
stateDiagram-v2
    [*] --> ACTIVE : observed in exchange list or trading bars
    ACTIVE --> ACTIVE : normal trading sessions
    ACTIVE --> COVERAGE_GAP : expected trading session missing (NEVER auto-marks delisted!)
    COVERAGE_GAP --> ACTIVE : missing session arrives later / holiday override added
    COVERAGE_GAP --> DELISTED_REPORTED : provider symbol list reports delisted
    ACTIVE --> DELISTED_REPORTED : provider symbol list reports delisted
    DELISTED_REPORTED --> DELISTED_CONFIRMED : dated official evidence recorded (e.g. Tiingo/SEC/exchange)

    note right of DELISTED_CONFIRMED
        Historical bars are NEVER deleted or rewritten.
        Active daily fetching stops automatically once confirmed.
    end note
```
