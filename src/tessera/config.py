"""Configuration, data-home layout, secret redaction, and bounded mount probes."""

from __future__ import annotations

import logging
import os
import threading
import tomllib
from pathlib import Path
from typing import Any

import tomlkit
from pydantic import BaseModel, ConfigDict, Field, field_validator

from tessera.errors import ArchiveOfflineError, ConfigError

__all__ = [
    "DEFAULT_HOME_ENV",
    "SecretRedactor",
    "TesseraConfig",
    "TieringConfig",
    "init_home",
    "load_config",
    "load_dotenv_if_present",
    "probe_path_accessible",
    "resolve_home",
]

DEFAULT_HOME_ENV = "TESSERA_HOME"
ARCHIVE_ROOT_ENV = "TESSERA_ARCHIVE_ROOT"


class TieringConfig(BaseModel):
    """Automatic Warm DB -> Cold Parquet tiering settings."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool = True
    archive_after_days: int = Field(default=90, ge=1)
    batch_limit: int = Field(default=32, ge=1)


class TesseraConfig(BaseModel):
    """Resolved Tessera data-home configuration."""

    model_config = ConfigDict(extra="forbid")

    data_home: Path
    archive_root: Path
    env_file: Path | None = None
    tiering: TieringConfig = Field(default_factory=TieringConfig)
    mount_probe_timeout_s: float = Field(default=5.0, gt=0.0, le=60.0)
    default_lookback_days: int = Field(default=14, ge=0, le=365)

    @field_validator("data_home", "archive_root", mode="before")
    @classmethod
    def _expand_path(cls, value: Any) -> Path:
        return Path(value).expanduser().resolve()

    @field_validator("env_file", mode="before")
    @classmethod
    def _expand_opt_path(cls, value: Any) -> Path | None:
        if value is None or value == "":
            return None
        return Path(value).expanduser().resolve()

    @property
    def catalog_path(self) -> Path:
        """SQLite WAL catalog and warm daily database path."""
        return self.data_home / "catalog.sqlite"

    @property
    def receipts_dir(self) -> Path:
        """Compressed raw provider responses directory."""
        return self.data_home / "receipts"

    @property
    def snapshots_dir(self) -> Path:
        """Immutable frozen backtest snapshots directory."""
        return self.data_home / "snapshots"

    @property
    def subscriptions_path(self) -> Path:
        """Central subscriptions TOML file."""
        return self.data_home / "subscriptions.toml"

    @property
    def data_map_path(self) -> Path:
        """Auto-generated human/agent discovery map."""
        return self.data_home / "DATA_MAP.md"


def resolve_home(home: Path | str | None = None) -> Path:
    """Resolve the Tessera home directory from explicit argument, env, or default."""
    if home is not None:
        return Path(home).expanduser().resolve()
    env_val = os.environ.get(DEFAULT_HOME_ENV)
    if env_val:
        return Path(env_val).expanduser().resolve()
    return (Path.home() / ".tessera").resolve()


def init_home(
    home: Path | str | None = None,
    *,
    archive_root: Path | str | None = None,
    archive_after_days: int = 90,
) -> TesseraConfig:
    """Create a Tessera data home with default config.toml and subscriptions.toml."""
    home_path = resolve_home(home)
    archive_path = (
        Path(archive_root).expanduser().resolve()
        if archive_root is not None
        else (home_path / "archive").resolve()
    )
    home_path.mkdir(parents=True, exist_ok=True)
    archive_path.mkdir(parents=True, exist_ok=True)
    (home_path / "receipts").mkdir(exist_ok=True)
    (home_path / "snapshots").mkdir(exist_ok=True)

    cfg_file = home_path / "config.toml"
    if not cfg_file.exists():
        doc = tomlkit.document()
        doc.add(tomlkit.comment("Tessera v0.5 configuration"))
        store_tbl = tomlkit.table()
        store_tbl.add("archive_root", str(archive_path))
        store_tbl.add("mount_probe_timeout_s", 5.0)
        store_tbl.add("default_lookback_days", 14)
        doc.add("store", store_tbl)

        tier_tbl = tomlkit.table()
        tier_tbl.add("enabled", True)
        tier_tbl.add("archive_after_days", archive_after_days)
        tier_tbl.add("batch_limit", 32)
        doc.add("tiering", tier_tbl)
        cfg_file.write_text(tomlkit.dumps(doc), encoding="utf-8")

    subs_file = home_path / "subscriptions.toml"
    if not subs_file.exists():
        sdoc = tomlkit.document()
        sdoc.add(tomlkit.comment("Tessera central subscription list"))
        sdoc.add("subscriptions", tomlkit.aot())
        subs_file.write_text(tomlkit.dumps(sdoc), encoding="utf-8")

    return load_config(home_path)


def load_dotenv_if_present(env_path: Path) -> list[str]:
    """Load KEY=VALUE pairs from a local .env file without overriding existing env vars."""
    if not env_path.is_file():
        return []
    loaded: list[str] = []
    for raw_line in env_path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[7:].strip()
        if "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip()
        if not key:
            continue
        if len(val) >= 2 and val[0] == val[-1] and val[0] in ("'", '"'):
            val = val[1:-1]
        if key not in os.environ:
            os.environ[key] = val
            loaded.append(key)
    return loaded


def load_config(home: Path | str | None = None) -> TesseraConfig:
    """Load config.toml (and optional .env) from a Tessera data home."""
    home_path = resolve_home(home)
    load_dotenv_if_present(home_path / ".env")
    cfg_file = home_path / "config.toml"
    if not cfg_file.is_file():
        raise ConfigError(
            f"Tessera data home not initialized at {home_path} (missing {cfg_file.name}). "
            "Run init_home() or `tessera init` first."
        )
    try:
        raw = tomllib.loads(cfg_file.read_text(encoding="utf-8"))
    except Exception as exc:
        raise ConfigError(f"Failed to parse {cfg_file}: {exc}") from exc

    store = raw.get("store", {})
    tiering = raw.get("tiering", {})
    env_file_raw = store.get("env_file")
    if env_file_raw:
        load_dotenv_if_present(Path(str(env_file_raw)).expanduser().resolve())
    archive_env = os.environ.get(ARCHIVE_ROOT_ENV)
    archive_val = archive_env or store.get("archive_root") or str(home_path / "archive")
    try:
        return TesseraConfig(
            data_home=home_path,
            archive_root=Path(archive_val),
            env_file=env_file_raw,
            tiering=TieringConfig(**tiering),
            mount_probe_timeout_s=float(store.get("mount_probe_timeout_s", 5.0)),
            default_lookback_days=int(store.get("default_lookback_days", 14)),
        )
    except Exception as exc:
        raise ConfigError(f"Invalid configuration in {cfg_file}: {exc}") from exc


def probe_path_accessible(path: Path | str, *, timeout_s: float = 5.0) -> bool:
    """Check path accessibility on a daemon thread so hung mounts / TCC prompts fail fast (EC-10).

    Raises:
        ArchiveOfflineError: If the path does not exist, is unreadable, or times out.
    """
    target = Path(path)
    result: dict[str, Any] = {}

    def _check() -> None:
        try:
            exists = target.exists()
            readable = os.access(target, os.R_OK) if exists else False
            result["ok"] = exists and readable
            result["exists"] = exists
        except OSError as exc:
            result["error"] = exc

    thread = threading.Thread(target=_check, daemon=True)
    thread.start()
    thread.join(timeout=timeout_s)
    if thread.is_alive():
        raise ArchiveOfflineError(
            f"Path probe timed out after {timeout_s:.1f}s for {target} "
            "(volume may be unmounted or blocked by macOS privacy permissions)"
        )
    if "error" in result:
        raise ArchiveOfflineError(f"Path inaccessible at {target}: {result['error']}")
    if not result.get("ok", False):
        reason = "does not exist" if not result.get("exists") else "is not readable"
        raise ArchiveOfflineError(f"Archive path {target} {reason}")
    return True


class SecretRedactor(logging.Filter):
    """Scrubs registered API keys and secrets from log records and strings (EC-09)."""

    def __init__(self) -> None:
        super().__init__()
        self._lock = threading.Lock()
        self._secrets: set[str] = set()

    def register(self, secret: str | None) -> None:
        """Register a secret value to scrub (ignores short/empty strings)."""
        if secret and len(secret) >= 4:
            with self._lock:
                self._secrets.add(secret)

    def redact(self, text: str) -> str:
        """Return text with every registered secret replaced by [REDACTED]."""
        with self._lock:
            secrets = tuple(sorted(self._secrets, key=len, reverse=True))
        out = text
        for secret in secrets:
            if secret in out:
                out = out.replace(secret, "[REDACTED]")
        return out

    def filter(self, record: logging.LogRecord) -> bool:
        """Redact formatted log message in place."""
        if isinstance(record.msg, str):
            record.msg = self.redact(record.msg)
        if record.args:
            if isinstance(record.args, dict):
                record.args = {
                    k: self.redact(v) if isinstance(v, str) else v for k, v in record.args.items()
                }
            elif isinstance(record.args, tuple):
                record.args = tuple(
                    self.redact(a) if isinstance(a, str) else a for a in record.args
                )
        return True
