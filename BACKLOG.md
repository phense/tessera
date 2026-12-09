# Roadmap & Backlog

Ordered by priority.

## Status legend

- `⭕` Open
- `🔄` In progress
- `✅` Complete

## Completed (`v0.6.0`)

- ✅ **Core storage & tiering:** SQLite WAL + FTS5 catalog and warm store, Hive-partitioned ZSTD Cold Parquet archive, ephemeral `:memory:` DuckDB query/streaming engine, verified Warm→Cold tiering, shared multi-symbol Cold Parquet support, and SHA-256-verified immutable backtest snapshots.
- ✅ **Acquisition & provenance:** Declarative `subscriptions.toml`, compressed `.gz` receipt store with multi-member gzip decoding, atomic SQLite quota ledger, row-level quarantine, compact `data_changes` correction audit, exact `Decimal` split-ratio math, and zero-pandas exchange calendars (`XNYS`, `XETR`).
- ✅ **Eight provider adapter families:** EODHD (plus idempotent offline `.json.gz` receipt adoption), ECB SDMX, FRED, Federal Reserve H.10, Cboe, Massive.com, SEC EDGAR, Nasdaq Splits, and Tiingo supported ticker listings.
- ✅ **Legacy consolidation & deduplication:** Read-only external Parquet/SQLite scanner (with Hive fast path), overlap detection, bounded monthly/yearly bucketed DuckDB deduplication with value-conflict reporting, readback verification, and SHA-256-verified retirement manifests.
- ✅ **Read-only MCP server (`v0.6`):** `tessera-mcp` / `tessera mcp` over `stdio` and `streamable-http` with 9 bounded, `readOnlyHint=true` tools and the `tessera://data-map` resource.
- ✅ **Documentation & diagnostics:** `tessera doctor`, `.env` / `env_file` resolution with `SecretRedactor`, [User Guide](docs/USER_GUIDE.md), [Developer Guide & Reference](docs/DEVELOPER_GUIDE.md) with GitHub-native Mermaid UML diagrams, and [Feature Reference](docs/FEATURES.md).

## Planned / Open

- ⭕ **Additional public macro/statistics adapters:** Bundesbank, US Treasury yield curve, NY Fed, CFTC Commitments of Traders.
- ⭕ **Optional PostgreSQL warm-store backend:** SQLAlchemy/psycopg warm backend behind the same `CatalogDB` interface for shared multi-user deployments.
- ⭕ **Additional exchange calendars:** Expand bundled `sessions.json` beyond `XNYS` and `XETR` (e.g., `XLON`, `XTKS`, `XHKG`).
- ⭕ **PyPI publication:** Automated tag-triggered release workflow for `tessera-data`.
