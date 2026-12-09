# 01 — Components, Layers & Dependency Rules

## Layered Component Architecture

Dependencies flow strictly **top-down**. Lower layers never import from upper layers. Adapters
depend only on `models/` and `adapters/base.py` (pure request-building and parsing; no direct
database or filesystem writes).

```mermaid
flowchart TB
    subgraph Interface["1. Interface Layer"]
        PY["Python API (tessera.read / find / run / snapshot / consolidate)"]
        CLI["CLI (tessera commands)"]
        MCP["MCP Server (v0.6 read-only wrapper)"]
        DM["DATA_MAP.md Generator"]
    end

    subgraph Orchestration["2. Orchestration Layer"]
        SUB["Subscription Runner (subscriptions.toml)"]
        ING["Ingest Pipeline (fetch -> receipt -> parse -> validate -> upsert)"]
        CONS["Consolidation & Dedup Engine"]
        TIER["Tiering Manager (Warm DB -> Cold Parquet)"]
        SNAP["Snapshot Manager (freeze / verify / load)"]
    end

    subgraph DiscoveryAndQuery["3. Unified Read & Discovery Layer"]
        CAT["Catalog & Search (FTS5 + typed filters + legacy registry)"]
        READ["Unified Reader (Warm DB UNION Cold Parquet + Split/Basis Engine)"]
        DUCK["In-Memory DuckDB Query Engine (zero persistent .duckdb files)"]
    end

    subgraph Adapters["4. Provider Adapters (Pluggable)"]
        BASE["Adapter Protocol & Registry"]
        A1["EODHD"]
        A2["ECB"]
        A3["FRED / Fed"]
        A4["Cboe"]
        A5["Massive.com"]
        A6["SEC EDGAR"]
        A7["Nasdaq Splits"]
        A8["Tiingo"]
    end

    subgraph Storage["5. Storage & Evidence Layer"]
        DB["Warm Database & Catalog (SQLite WAL; optional PG URL)"]
        PQ["Canonical Parquet Archive (Hive-partitioned by model/source/year)"]
        RCPT["Raw Receipt Store (.gz blobs + SHA-256)"]
        QUOTA["Provider Quota Ledger (per-day & per-minute)"]
        EXT["External Legacy Roots (read-only Parquet / SQLite / PG)"]
    end

    subgraph Foundation["6. Foundation Layer (Pure, Zero I/O)"]
        MOD["Canonical Models, Arrow Schemas & Decimal Split Math"]
        CAL["Lightweight Exchange Calendars (sessions.json)"]
        CFG["Config, Secrets & Errors"]
    end

    CLI --> PY
    MCP --> PY
    PY --> READ
    PY --> CAT
    PY --> SUB
    PY --> CONS
    PY --> SNAP
    CAT --> DM

    SUB --> ING
    SUB --> TIER
    ING --> BASE
    ING --> RCPT
    ING --> QUOTA
    ING --> DB
    ING --> PQ
    ING --> CAT

    TIER --> DB
    TIER --> PQ
    TIER --> DUCK
    TIER --> CAT

    CONS --> CAT
    CONS --> DUCK
    CONS --> EXT
    CONS --> PQ
    CONS --> DB

    SNAP --> READ
    SNAP --> PQ

    READ --> CAT
    READ --> DB
    READ --> DUCK
    DUCK --> PQ
    DUCK --> EXT

    CAT --> DB
    CAT --> EXT

    BASE --> A1
    BASE --> A2
    BASE --> A3
    BASE --> A4
    BASE --> A5
    BASE --> A6
    BASE --> A7
    BASE --> A8

    Adapters --> Foundation
    Storage --> Foundation
    DiscoveryAndQuery --> Foundation
    Orchestration --> Foundation
```

---

## Minimal Adapter Contract (`adapters/base.py`)

In v0.1, `adapters/base.py` (1,257 LOC) + `adapters/conformance/` (1,424 LOC) were larger than all
real adapters combined. In v2, an adapter is a **pure, stateless class** with ~5 methods:

```mermaid
classDiagram
    class Adapter {
        <<protocol>>
        +name: str
        +capabilities: tuple~Capability, ...~
        +credential_env: str | None
        +rate_limits: RateLimit
        +build_requests(spec: FetchSpec) list~HttpRequest~
        +parse(request: HttpRequest, raw_body: bytes, meta: ResponseMeta) ParseResult
    }

    class Capability {
        +model: DataModel
        +interval: Interval
        +asset_classes: tuple~AssetClass, ...~
        +default_basis: PriceBasis
        +supports_bulk: bool
        +cost_units: int
    }

    class HttpRequest {
        +method: str
        +url: str
        +params: dict~str, str~
        +headers: dict~str, str~
        +endpoint: str
        +cost_units: int
        +auth_header_only: bool
    }

    class ParseResult {
        +records: list~dict~
        +quarantined: list~QuarantineRow~
        +empty_confirmed: bool
        +next_requests: list~HttpRequest~
        +source_notes: str | None
    }

    class RateLimit {
        +units_per_day: int | None
        +requests_per_minute: int | None
        +quota_reset_tz: str
    }

    Adapter --> Capability
    Adapter --> RateLimit
    Adapter ..> HttpRequest : builds
    Adapter ..> ParseResult : returns
```

### Key Adapter Rules
1. **Pure I/O separation:** Adapters never open HTTP connections, read `.env`, or write to disk. The
   central HTTP transport injects credentials (always in headers where supported, never logged),
   enforces quota before sending, saves the raw `.gz` receipt, and passes bytes into `parse()`.
2. **Dynamic registration:** Built-in adapters are registered in `adapters/registry.py`; third-party
   adapters can register via standard Python `entry_points` (`tessera.adapters`) or
   `registry.register(MyAdapter())` without touching core code.
3. **All 8 v2.0 adapters:**
   - `eodhd` — US/Xetra/Forex daily bars, `.INDX` closes, splits, dividends, bulk/exchange lists,
     legacy receipt adoption
   - `ecb` — FX rates (EURUSD) & Eurozone macro series (`UNIT_MULT`-safe `Decimal` scaling)
   - `fred_fed` — FRED macro series (with user API key) + Federal Reserve H.10 / NY Fed / Treasury
     public feeds
   - `cboe` — VIX family, `SPX_History.csv` cross-check, put/call stats
   - `massive` — Equity/index daily & minute bars, splits, dividends (works on free & paid tiers)
   - `sec_edgar` — Company facts / fundamentals (User-Agent compliant, no API key required)
   - `nasdaq_splits` — Official Nasdaq split calendar (cross-check against vendor split errors)
   - `tiingo` — Free supported-tickers universe CSV (cross-check for delisted US listings)

---

## Core Dependency & Package Constraints

- **Core Python dependencies (target ≤ 7 packages):**
  `duckdb`, `pyarrow`, `httpx` (or `urllib3`), `pydantic`, `tomlkit`, `click`/`argparse`
  *(optional extras: `pandas`, `polars`, `psycopg`, `mcp` in v2.1)*
- **Zero persistent `.duckdb` files:** DuckDB is instantiated exclusively as `duckdb.connect(":memory:")`
  per query/operation (or pooled read-only in-memory connection) to query Parquet files and perform
  fast consolidation/deduplication. Concurrent processes can never collide on DuckDB file locks.
- **Zero cyclic imports:** Enforced by module boundaries and verified by a single fast import-graph
  unit test.
