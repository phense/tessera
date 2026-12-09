# Tessera User Guide

[Docs Home](README.md) · **User Guide** · [Developer Guide](DEVELOPER_GUIDE.md) · [Features](FEATURES.md) · [UML Blueprint](architecture/uml/README.md)

Tessera keeps your local market data in one organized place so you can fetch it, read it consistently, and find it without remembering folder paths or database names.

## How Tessera stores your data

Think of Tessera like a desk and a filing cabinet:

- **Warm database (`catalog.sqlite`)** is your desk. It holds your catalog index, recent daily bars, splits, dividends, fundamentals, ticker listings, and audit history. Lookups take a few milliseconds.
- **Cold archive (`archive_root`, Parquet files)** is your filing cabinet. Completed prior years of daily data and high-volume datasets (minute bars and option chains) live here as compressed Parquet files.
- **Receipts (`receipts/`)** keep the original compressed responses from each provider so you can always trace where a number came from.

When you ask Tessera to read a stock or index, it merges your filing cabinet and your desk automatically. You make one `read()` call regardless of which years are warm and which are cold.

## Quick setup (5 minutes)

Tessera requires Python 3.12 or newer and [`uv`](https://docs.astral.sh/uv/).

1. Clone the repository and install dependencies:

   ```bash
   cd tessera
   uv sync
   ```

2. Initialize your Tessera data home (defaults to `~/.tessera`):

   ```bash
   uv run tessera init
   ```

   To store your Cold Parquet archive on an external drive, pass `--archive-root`:

   ```bash
   uv run tessera init --archive-root /path/to/external-archive --archive-after-days 75
   ```

3. Check that your setup is healthy:

   ```bash
   uv run tessera doctor
   ```

**Expected result:** `ok: True`, `archive_accessible: True`, and `sqlite_integrity: ok`.

### Configuring API keys (optional)

Free public sources (ECB, Federal Reserve H.10, Cboe, Nasdaq Splits, Tiingo ticker list, and SEC EDGAR with a contact User-Agent) work without paid keys.

To use keyed providers (EODHD, Massive.com, FRED):

1. Create `~/.tessera/.env` based on [`.env.example`](../.env.example), or point to an existing `.env` file by adding `env_file = "/path/to/your/.env"` under `[store]` in `~/.tessera/config.toml`.
2. Run `uv run tessera doctor` to confirm your keys are detected. The command prints only `True` or `False` per provider and never outputs key values.

## Everyday workflows

### 1. Subscribe to daily data and keep it updated

Tessera tracks ongoing feeds in `~/.tessera/subscriptions.toml`.

1. Add a subscription:

   ```bash
   uv run tessera subs add cboe VIX --model series_observations --asset-class cash_index
   uv run tessera subs add eodhd AAPL.US --calendar XNYS --history-start 2020-01-01
   ```

2. Run all active subscriptions:

   ```bash
   uv run tessera run
   ```

   Run `uv run tessera run --source eodhd` to refresh one provider only, or add `--archive` to move completed old years into Cold Parquet right after ingestion.

3. Pause or retire a symbol when you no longer need daily updates (stored history stays intact):

   ```bash
   uv run tessera subs pause eodhd AAPL.US
   uv run tessera subs remove eodhd AAPL.US
   ```

**Validation:** Running `uv run tessera run` a second time on the same trading day reports `fetched: 0` and skips already-current feeds.

### 2. Find your data in milliseconds

You can search from the terminal or inspect the auto-generated `~/.tessera/DATA_MAP.md`.

```bash
# Search by symbol or keyword
uv run tessera find SPX

# Filter by model or asset class
uv run tessera find AAPL --model daily_bars
uv run tessera find SPX --model option_chains --asset-class option

# Regenerate DATA_MAP.md on demand
uv run tessera data-map
```

Asset classes (`equity`, `cash_index`, `future`, `option`, `fx`, `macro`, `fundamental`) are part of every dataset ID, so cash index `SPX` and option chain `SPX` never get mixed up.

### 3. Read data in Python

Use `Tessera.open()` in scripts or notebooks:

```python
import datetime as dt
from tessera import PriceBasis, Tessera

with Tessera.open() as app:
    # Unified Cold + Warm read with exact rational split adjustment
    res = app.read(
        "eodhd:daily_bars:1d:equity:AAPL.US",
        start=dt.date(2015, 1, 1),
        basis=PriceBasis.SPLIT_ONLY,
    )
    print(res.table.num_rows, res.tiers_read, res.applied_splits)
```

- Use `PriceBasis.RAW` for unadjusted prices as originally traded.
- Use `PriceBasis.SPLIT_ONLY` to adjust historical OHLC prices cleanly for splits without mixing in dividend adjustments.
- For multi-million-row option chains or minute bars, stream bounded Arrow batches with `app.stream_files(...)` so memory stays flat.

### 4. Freeze a reproducible backtest snapshot

Before running an important backtest, freeze the exact dataset into an immutable snapshot so later provider corrections cannot silently change your inputs:

```python
import datetime as dt
from tessera import PriceBasis, Tessera

with Tessera.open() as app:
    snap = app.freeze_snapshot(
        "backtest_q4",
        dataset_id="eodhd:daily_bars:1d:equity:AAPL.US",
        start=dt.date(2015, 1, 1),
        basis=PriceBasis.SPLIT_ONLY,
    )
    # Later, reload with automatic SHA-256 verification
    table, manifest = app.load_snapshot("backtest_q4")
```

If anyone modifies or corrupts the snapshot Parquet file on disk, `load_snapshot()` raises an error instead of returning altered data.

### 5. Consolidate scattered legacy folders safely

If you already have overlapping Parquet directories or legacy SQLite files, onboard them in two safe stages:

1. Register each legacy folder read-only and detect overlaps:

   ```bash
   uv run tessera register-legacy /path/to/legacy_a --source legacy_a --model option_chains --interval 2min --asset-class option
   uv run tessera register-legacy /path/to/legacy_b --source legacy_b --model option_chains --interval 2min --asset-class option
   uv run tessera overlaps
   ```

2. Run a non-destructive dry-run consolidation to see exact duplicates and real value conflicts:

   ```bash
   uv run tessera consolidate \
     --datasets legacy_a:option_chains:2min:option:SPX legacy_b:option_chains:2min:option:SPX \
     --target-source massive \
     --key date symbol expiration strike call_put snapshot \
     --value-cols bid ask \
     --date-col date
   ```

3. Add `--apply` to write canonical Parquet files, verify every row by readback, and generate a retirement manifest (legacy files remain untouched):

   ```bash
   uv run tessera consolidate ... --apply
   ```

4. Only when you are satisfied with the verified canonical output, delete the superseded legacy files using the manifest:

   ```bash
   uv run tessera retire /path/to/retirement-manifest.json --confirm-delete
   ```

> [!IMPORTANT]
> `tessera consolidate --apply` never deletes legacy files automatically. `tessera retire --confirm-delete` re-verifies every canonical Parquet file's SHA-256 digest before removing any legacy file and aborts immediately on any mismatch.

## Connecting AI assistants via MCP

Tessera includes a read-only Model Context Protocol (MCP) server (`tessera-mcp`) so AI assistants such as Claude Code, Codex, or Claude Desktop can search your catalog and inspect data directly without guessing paths.

Add this entry to your MCP client configuration:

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

Pass `"--home", "/custom/path"` inside `args` if your Tessera home is not `~/.tessera`.

> [!TIP]
> All nine MCP tools (`tessera_data_map`, `tessera_where`, `tessera_doctor`, `tessera_find`, `tessera_describe`, `tessera_read`, `tessera_query_parquet`, `tessera_changes`, `tessera_overlaps`) are strictly read-only, advertise `readOnlyHint=true`, cap output rows automatically, and never print API keys.

## Troubleshooting

### External archive drive is disconnected

- **What you see:** `ArchiveOfflineError` during `read()`, `archive`, or `tessera doctor` (`archive_accessible: false`).
- **Likely cause:** Your external SSD is unmounted or macOS privacy settings blocked access.
- **First check:** Run `uv run tessera doctor` to inspect `archive_error`.
- **Fix:** Reconnect the drive (or grant Terminal/host disk access in macOS System Settings), then rerun `uv run tessera doctor` and confirm `archive_accessible: true`. Offline checks never delete your catalog metadata or warm database rows.

### Keyed provider fails with `AuthError`

- **What you see:** `tessera run` logs an authentication error for `eodhd`, `massive`, or `fred`.
- **Likely cause:** The required environment variable is missing from your shell, `~/.tessera/.env`, and any configured `env_file`.
- **First check:** Run `uv run tessera doctor` and check `credentials_configured`.
- **Fix:** Set the key in `~/.tessera/.env` (or configure `env_file` in `config.toml`), then rerun `uv run tessera doctor` until the key shows `True`.

### `tessera_read` rejects an `option_chains` or `intraday_bars` dataset

- **What you see:** `ValidationError` stating the dataset uses a high-volume model.
- **Likely cause:** Option chains and minute bars can contain tens of millions of rows and must be queried in bounded slices.
- **Fix:** Use `tessera_query_parquet` (via MCP) with `start`, `end`, `columns`, and `limit`, or `app.stream_files(...)` in Python.

### Provider rate limit or daily quota reached

- **What you see:** `QuotaExceededError` or `deferred > 0` in `tessera run`.
- **Likely cause:** Tessera stopped before exceeding the provider's configured daily or per-minute limit.
- **Fix:** Wait for the provider window to reset (one minute for per-minute limits, next quota day for daily limits) and rerun `uv run tessera run`. Already-fetched datasets are skipped automatically.

## Glossary

- **Dataset ID:** Canonical five-part identifier `<source>:<model>:<interval>:<asset_class>:<symbol>` (for example `eodhd:daily_bars:1d:equity:AAPL.US`).
- **Warm DB:** The local SQLite WAL database (`catalog.sqlite`) holding metadata and recent daily tables.
- **Cold Parquet:** Immutable ZSTD-compressed Parquet files stored under `archive_root` and queried via ephemeral `:memory:` DuckDB.
- **Receipt:** The original compressed HTTP payload (`.gz`) stored alongside its SHA-256 digest and capture timestamp.
- **Frozen Snapshot:** An immutable, SHA-256-verified Parquet export pinned for reproducible backtests.
- **Retirement Manifest:** A JSON record written by `consolidate --apply` linking verified canonical Parquet digests to superseded legacy files so deletion stays an explicit second step.
