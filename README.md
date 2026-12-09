# Tessera

**Get data. Keep data unified. Find data.**

Tessera (`tessera-data` v0.6) is a lean, self-hosted, Apache-2.0 market-data layer for individual researchers, quantitative analysts, and AI coding agents. It unifies acquisition, provenance, warm/cold storage, split adjustment, legacy archive consolidation, fast discovery, and a read-only MCP server behind one Python API and CLI — without requiring a database server, a cloud warehouse, or persistent DuckDB lock files.

## Why Tessera

Research projects accumulate market data across incompatible SQLite databases, Hive-partitioned Parquet folders, and vendor response caches. Backtests quietly break when adjusted and raw prices mix, when external SSDs disconnect, or when overlapping folders silently disagree.

Tessera solves this with a minimal, single-machine architecture:

- **One SQLite catalog (`catalog.sqlite`, WAL + FTS5)** tracks every dataset, partition, receipt, change audit entry, quarantine row, quota counter, and frozen snapshot.
- **Warm-to-cold tiering** keeps recent daily bars in SQLite for fast writes and archives completed years to Hive-partitioned Parquet (`year=YYYY/part.parquet`) verified by readback before pruning.
- **Ephemeral `:memory:` DuckDB** queries Parquet archives and deduplicates overlapping legacy stores on demand — zero persistent `.duckdb` files, zero file-lock contention.
- **Receipt-backed provenance** stores raw gzipped provider responses alongside SHA-256 checksums, logs provider corrections in `data_changes`, and quarantines malformed rows without poisoning good series.
- **Two-stage legacy consolidation** indexes existing Parquet folders and SQLite databases read-only, detects overlapping datasets, deduplicates via DuckDB with explicit conflict reporting, and protects legacy files until a verified retirement manifest is explicitly confirmed.

## Quickstart (5 Minutes)

Requires Python 3.12+ and [`uv`](https://docs.astral.sh/uv/) (or `pip`).

```bash
# Install in a local environment
uv sync

# Initialize a Tessera home (defaults to ~/.tessera, overridable via TESSERA_HOME)
uv run tessera init

# Inspect paths and health
uv run tessera where
uv run tessera doctor
```

Configure optional API keys in `<TESSERA_HOME>/.env` (see [`.env.example`](.env.example)); free providers (ECB, Fed H.10, Cboe, SEC EDGAR, Nasdaq Splits) work without keys.

### Python API

```python
import datetime as dt
from tessera import AssetClass, DataModel, Interval, PriceBasis, Tessera

with Tessera.open() as app:
    # 1. Subscribe and update incrementally
    app.subs_add(source="eodhd", symbol="AAPL.US", model=DataModel.DAILY_BARS, calendar="XNYS")
    app.run(source_filter="eodhd")

    # 2. Discover datasets in milliseconds
    hits = app.find("AAPL")

    # 3. Read unified Cold (Parquet) + Warm (SQLite) history with exact split ratios
    result = app.read("eodhd:daily_bars:1d:equity:AAPL.US", basis=PriceBasis.SPLIT_ONLY)
    print(result.table.num_rows, result.applied_splits)

    # 4. Freeze an immutable, SHA-256-verified backtest snapshot
    snap = app.freeze_snapshot(
        "backtest_2026q4",
        dataset_id="eodhd:daily_bars:1d:equity:AAPL.US",
        start=dt.date(2015, 1, 1),
        basis=PriceBasis.SPLIT_ONLY,
    )
    table, manifest = app.load_snapshot("backtest_2026q4")
```

### CLI Overview

```bash
# Discovery & catalog
tessera find SPX --model option_chains
tessera overlaps
tessera data-map

# Subscriptions & scheduled updates
tessera subs add eodhd AAPL.US --calendar XNYS
tessera run --source eodhd --archive

# Two-stage legacy onboarding & consolidation
tessera register-legacy /path/to/parquet_dir --source legacy_a --model option_chains --interval 2min --asset-class option
tessera consolidate \
  --datasets legacy_a:option_chains:2min:option:SPX legacy_b:option_chains:2min:option:SPX \
  --target-source massive \
  --key date symbol expiration strike call_put snapshot \
  --value-cols bid ask \
  --date-col date
# Add --apply to write canonical Parquet + retirement manifest; legacy files stay untouched until:
tessera retire /path/to/retirement-manifest.json --confirm-delete
# Start the read-only MCP server (for Claude Code, Codex, Claude Desktop)
uv run tessera-mcp
# or: uv run tessera mcp
```

## MCP Server (AI Assistants)

Tessera v0.6 ships a read-only MCP server exposing 9 bounded tools (`tessera_data_map`, `tessera_where`, `tessera_doctor`, `tessera_find`, `tessera_describe`, `tessera_read`, `tessera_query_parquet`, `tessera_changes`, `tessera_overlaps`) and the `tessera://data-map` resource:

```json
{
  "mcpServers": {
    "tessera": {
      "command": "uv",
      "args": ["--directory", "/path/to/tessera", "run", "tessera-mcp"]
    }
  }
}
```

## Supported Provider Families

| Family | Source Key | Auth Env Var | Models | Notes |
|---|---|---|---|---|
| EODHD | `eodhd` | `EODHD_API_KEY` | Daily bars, index EOD, dividends, splits | Pins `fmt=json`; flags pre-split-adjusted volume (`EC-03`) |
| ECB SDMX | `ecb` | None | FX & macro series observations | Exact `UNIT_MULT` decimal scaling |
| FRED / Fed H.10 | `fred`, `fed` | `FRED_API_KEY` / None | Macro & FX series observations | Skips `.` / `ND` missing markers cleanly |
| Cboe | `cboe` | None | Cash index series (VIX, SPX) | Named-column CSV parsing |
| Massive.com | `massive` | `MASSIVE_API_KEY` | Daily/intraday bars, dividends, splits | UTC session dates (handles overnight starts); strict split validation |
| SEC EDGAR | `sec_edgar` | `SEC_EDGAR_USER_AGENT` | Companyfacts fundamentals | Rate-limited with required User-Agent header |
| Nasdaq Splits | `nasdaq_splits` | None | Corporate-action splits | Parses `N:M` and `N-for-M` exact ratios |
| Tiingo | `tiingo` | None | Supported ticker listings | Streams public zipped CSV catalog |

## Documentation

All documentation lives under [`docs/`](docs/README.md):

- [Documentation Home](docs/README.md) — Overview and audience routing
- [User Guide](docs/USER_GUIDE.md) — Plain-language setup, everyday workflows, MCP setup, and troubleshooting
- [Developer Guide & Reference](docs/DEVELOPER_GUIDE.md) — Architecture, GitHub-native UML diagrams, Python/CLI/MCP reference, and custom adapter guide
- [Feature Reference](docs/FEATURES.md) — Complete overview of capabilities in v0.6
- [Design Goals & Principles](docs/OVERARCHING_GOALS.md) — Core mission, boundaries, and explicit non-goals
- [Detailed UML Blueprint](docs/architecture/uml/README.md) — Deep-dive diagrams and edge-case invariant matrix (`EC-01`–`EC-13`)

## Development

```bash
uv run ruff check src tests
uv run mypy src
uv run pytest -v
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE).
