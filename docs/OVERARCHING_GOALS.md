# Tessera — Design Goals & Architectural Principles

[Docs Home](README.md) · [User Guide](USER_GUIDE.md) · [Developer Guide](DEVELOPER_GUIDE.md) · [Features](FEATURES.md) · **Design Goals**

---

## 1. Core Mission

> **Get data. Keep data unified. Find data.**

Tessera is a lean, open-source (Apache-2.0), self-hosted Python market-data layer built for **backtesting, forward-testing, market research, and automated daily briefings**.

Each user runs Tessera locally with their own provider API keys. Tessera replaces scattered scripts, ad-hoc caches, duplicate SQLite/Parquet fragments, and tribal path knowledge with **one unified data layer and one authoritative catalog**.

### Why Tessera Exists

1. **Over ad-hoc database + AI SQL queries:**
   An AI assistant can write SQL, but without a unified catalog and domain rules it misses existing multi-year Parquet archives, mixes adjustment bases (`raw` vs. `split_only` vs. `provider_adjusted`), overlooks missing trading sessions or bad splits, and cannot prove which exact data version fed a backtest. Tessera enforces discoverability, data quality, corporate-action traceability, and reproducible reads as first-class guarantees.
2. **Over live-fetch provider wrappers:**
   Live-fetch facades do not provide a unified long-term store, raw-response evidence, or per-provider quota protection. Tessera is **storage-first, catalog-first, and provenance-aware** with minimal dependencies, owning the full lifecycle from acquisition through warm daily serving to cold Parquet archives and read-only MCP access.

---

## 2. Overarching Functional Goals

### G1 — Instant, Zero-Mystery Data Discovery ("Find Data")
- A fresh script or AI session with zero prior context locates any series in milliseconds without guessing table names or directory trees.
- The catalog unambiguously distinguishes **source, data model, interval, asset class, symbol, adjustment basis, date coverage, and storage tier**.
- Cash indexes, ETF proxies, futures, and option chains are strictly separated by `asset_class` so identical ticker roots never collide.
- Discoverability is exposed consistently via the Python API, CLI (`tessera find`, `tessera where`, `tessera doctor`), auto-maintained `DATA_MAP.md`, and the read-only MCP server (`tessera-mcp`).

### G2 — Dynamic, Adapter-Based Acquisition ("Get Data")
- Adding a provider requires implementing a narrow, pure `Adapter` protocol (`build_requests` + `parse`) without modifying the core engine.
- **Self-hosted credentials & quota safety:** Users supply their own keys via environment variables or local `.env` files (never committed, never logged). A SQLite-backed quota tracker enforces daily and per-minute provider limits atomically.
- **Central subscriptions (`subscriptions.toml`):** One declarative file controls what is fetched, from which provider, and with what lookback window. Pausing or retiring a symbol stops daily fetches while preserving stored history.
- **Built-in provider ecosystem:** EODHD, Massive.com, FRED, Federal Reserve H.10, ECB SDMX, Cboe, SEC EDGAR, Nasdaq split calendar, and Tiingo supported tickers.

### G3 — Unified Two-Tier Storage & Lifecycle ("Keep Data Unified")
- **Warm database (`catalog.sqlite`, SQLite WAL + FTS5):** Holds the central catalog, quota ledger, audit/quarantine tables, corporate actions, fundamentals, ticker listings, and recent daily bars for fast daily queries.
- **Cold & high-volume long-term archive (Parquet + ephemeral `:memory:` DuckDB):** Completed daily years archive cleanly from SQLite into ZSTD Parquet after a configurable retention window, verified by readback before pruning. High-volume minute bars and option chains live directly in Cold Parquet and stream in bounded Arrow batches.
- **Zero persistent `.duckdb` files:** DuckDB runs strictly `:memory:` over immutable Parquet files, preventing single-writer file-lock contention across concurrent processes.

### G4 — Safe Consolidation & Deduplication of Legacy Holdings
- Existing market-data archives scattered across overlapping Parquet directories and legacy SQLite databases are unified in two safe stages:
  1. **Discover:** Register existing stores read-only so everything is immediately findable and overlaps are visible.
  2. **Consolidate:** Deduplicate overlapping stores via bucketed `:memory:` DuckDB with explicit source priority, conflict reporting, readback verification, and SHA-256 retirement manifests. Legacy files are never deleted automatically before verification and explicit user confirmation.

### G5 — Proportional, Backtest-Safe Provenance
- **Raw source receipts:** Original provider HTTP payloads are stored compressed (`.gz` + SHA-256 + `captured_at`) per request batch, never per individual intraday candle.
- **Explainable changes:** Provider corrections to daily bars update the current row in place and log a compact `data_changes` audit entry linked to old and new receipts.
- **Exact split math:** Split ratios are parsed and stored as reduced exact `Decimal` fractions (`numerator / denominator`), respecting per-provider pre-adjusted volume flags so volume is never double-adjusted.
- **Row-level quarantine & honest coverage:** Malformed rows (all-zero OHLC, inverted high/low, NaN/Inf, invalid split terms) are quarantined without discarding valid rows in the same batch. Missing exchange sessions are reported honestly via lightweight calendars rather than fabricated.
- **Reproducible backtests:** Explicit immutable snapshots (`freeze_snapshot` / `load_snapshot`) materialize SHA-256-verified Parquet exports that remain unaffected by later provider restatements.

### G6 — Clean Open-Source Release
- **Apache-2.0** license with clean separation between public library code and private user configuration (`.env.example` only, 100% synthetic test fixtures, zero private paths or vendor data in the repository).

---

## 3. Explicit Non-Goals & Complexity Guardrails

Tessera is built for quantitative research, backtesting, and market analysis — not as a custom distributed database engine. We intentionally **do not build**:

- Cryptographic set-hashes for revision IDs
- Multi-phase crash-recovery outbox/drain protocols or custom publish journals
- Custom online catch-up rebuild engines in Python
- Write-ahead audit logs for plain TOML configuration files
- Per-record checksum chains on intraday minute candles or option quotes
- Persistent `.duckdb` files for multi-process metadata

**Core rule:** Delegate transactions, locking, full-text indexing, and columnar queries to SQLite WAL, PyArrow, and ephemeral `:memory:` DuckDB so the Python codebase remains small, readable, strictly typed, and verified by fast, high-signal tests.
