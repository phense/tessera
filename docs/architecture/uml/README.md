# Tessera — UML Architecture Blueprint

[Docs Home](../../README.md) · [User Guide](../../USER_GUIDE.md) · [Developer Guide](../../DEVELOPER_GUIDE.md) · **UML Blueprint**

This directory holds the detailed UML architecture specifications and edge-case invariant matrix for **Tessera**. For a single-page developer overview with complete Python/CLI/MCP API reference tables, start with the [Developer Guide](../../DEVELOPER_GUIDE.md).

## Architectural Principles

1. **Delegate storage primitives to storage engines:** SQLite (WAL) handles metadata, quota, transactional daily writes, and FTS5 discovery. Parquet stores immutable columnar data. Ephemeral `:memory:` DuckDB handles fast SQL filtering, streaming, and deduplication over Parquet with zero file-lock contention.
2. **One authoritative catalog, two transparent storage tiers:** Every dataset is registered in one catalog regardless of whether its rows reside in the warm DB, the canonical Cold Parquet archive, or an external read-only root.
3. **Current state + explainable audit + frozen snapshots:** Changes are logged with old/new values and raw receipt IDs; reproducible backtests use immutable SHA-256-verified snapshots.
4. **Proportional complexity:** Keep the codebase modular, strictly typed (`mypy --strict`), and backed by fast synthetic tests.

## Document Map

| Document | Contents |
|---|---|
| [01-components-and-layers.md](01-components-and-layers.md) | Package layers, strict top-down dependency DAG, adapter contract, and v0.6 read-only MCP layer |
| [02-domain-and-data-model.md](02-domain-and-data-model.md) | UML domain class diagram, SQLite WAL ER schema, canonical Parquet layout, and Arrow schemas |
| [03-sequences.md](03-sequences.md) | Sequence diagrams: Ingest, Unified Read + Split Adjustment, Warm→Cold Tiering, Consolidation/Dedup, Snapshot Freeze |
| [04-state-machines.md](04-state-machines.md) | State diagrams: Storage Tier Lifecycle, Subscription Lifecycle, Receipt/Ingest Lifecycle, Listing/Delisting Lifecycle |
| [05-edge-cases-and-invariants.md](05-edge-cases-and-invariants.md) | Edge-case & special-case invariant matrix (`EC-01`–`EC-13`) and core safety guarantees |
