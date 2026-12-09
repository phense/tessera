# Tessera

A lean, provenance-backed market-data layer for backtesting, quantitative research, and AI coding assistants.

## Scope & Hard Rails

- **Architecture first:** Keep changes aligned with `docs/OVERARCHING_GOALS.md`, `docs/DEVELOPER_GUIDE.md`, and `docs/architecture/uml/`.
- **Public-repo hygiene:** Apache-2.0 open-source repository. Never commit `.env` files (only `.env.example`), API keys, private paths, personal watchlists, or licensed vendor data. All tests use synthetic fixtures.
- **Complexity discipline:** Keep the codebase modular, strictly typed (`mypy --strict`), and backed by fast, high-signal tests. Delegate storage primitives to SQLite WAL, PyArrow, and ephemeral `:memory:` DuckDB — never create persistent `.duckdb` files or custom journal/outbox engines in Python.

## Key Documents

- `docs/README.md` — Documentation index
- `docs/USER_GUIDE.md` — User setup, workflows, MCP integration, and troubleshooting
- `docs/DEVELOPER_GUIDE.md` — As-built architecture, UML diagrams, Python/CLI/MCP reference, and adapter guide
- `docs/OVERARCHING_GOALS.md` — Design goals, boundaries, and non-goals
- `docs/architecture/uml/` — Detailed UML specifications and edge-case invariant matrix (`EC-01`–`EC-13`)
- `BACKLOG.md` — Project roadmap and open items
