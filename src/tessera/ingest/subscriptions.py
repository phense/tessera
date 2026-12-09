"""Plain TOML management for subscriptions.toml (UML State 2 — no write-ahead audit bloat)."""

from __future__ import annotations

import datetime as dt
import os
import tomllib
import uuid
from dataclasses import dataclass
from pathlib import Path

import tomlkit

from tessera.models import AssetClass, DataModel, Interval, SubStatus

__all__ = [
    "Subscription",
    "add_subscription",
    "load_subscriptions",
    "save_subscriptions",
    "set_subscription_status",
]


@dataclass(slots=True)
class Subscription:
    """One recurring data subscription in subscriptions.toml."""

    source: str
    symbol: str
    model: DataModel
    interval: Interval = Interval.D1
    asset_class: AssetClass = AssetClass.EQUITY
    calendar: str | None = None
    cadence: str = "daily"
    history_start: dt.date | None = None
    lookback_days: int = 14
    pin_warm: bool = False
    status: SubStatus = SubStatus.ACTIVE

    @property
    def sub_key(self) -> tuple[str, str, str, str]:
        return (self.source.lower(), self.symbol, self.model.value, self.interval.value)


def load_subscriptions(path: Path) -> list[Subscription]:
    """Read all subscriptions from subscriptions.toml."""
    if not path.is_file():
        return []
    raw = tomllib.loads(path.read_text(encoding="utf-8"))
    out: list[Subscription] = []
    for item in raw.get("subscriptions", []):
        hs = item.get("history_start")
        if isinstance(hs, str):
            hs_date: dt.date | None = dt.date.fromisoformat(hs)
        elif isinstance(hs, dt.date):
            hs_date = hs
        else:
            hs_date = None
        out.append(
            Subscription(
                source=str(item["source"]).lower(),
                symbol=str(item["symbol"]),
                model=DataModel(item["model"]),
                interval=Interval(item.get("interval", "1d")),
                asset_class=AssetClass(item.get("asset_class", "equity")),
                calendar=item.get("calendar"),
                cadence=str(item.get("cadence", "daily")),
                history_start=hs_date,
                lookback_days=int(item.get("lookback_days", 14)),
                pin_warm=bool(item.get("pin_warm", False)),
                status=SubStatus(item.get("status", "active")),
            )
        )
    return out


def save_subscriptions(path: Path, subs: list[Subscription]) -> None:
    """Atomically write subscriptions.toml cleanly via temp file + os.replace."""
    doc = tomlkit.document()
    doc.add(tomlkit.comment("Tessera central subscription list"))
    aot = tomlkit.aot()
    for sub in subs:
        tbl = tomlkit.table()
        tbl.add("source", sub.source.lower())
        tbl.add("symbol", sub.symbol)
        tbl.add("model", sub.model.value)
        tbl.add("interval", sub.interval.value)
        tbl.add("asset_class", sub.asset_class.value)
        if sub.calendar is not None:
            tbl.add("calendar", sub.calendar)
        tbl.add("cadence", sub.cadence)
        if sub.history_start is not None:
            tbl.add("history_start", sub.history_start)
        tbl.add("lookback_days", sub.lookback_days)
        tbl.add("pin_warm", sub.pin_warm)
        tbl.add("status", sub.status.value)
        aot.append(tbl)
    doc.add("subscriptions", aot)

    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.parent / f".{path.name}.{uuid.uuid4().hex}.tmp"
    try:
        tmp.write_text(tomlkit.dumps(doc), encoding="utf-8")
        os.replace(tmp, path)
    except Exception:
        tmp.unlink(missing_ok=True)
        raise


def add_subscription(path: Path, sub: Subscription) -> list[Subscription]:
    """Add or reactivate a subscription (preserving existing history if previously retired)."""
    subs = load_subscriptions(path)
    for idx, existing in enumerate(subs):
        if existing.sub_key == sub.sub_key:
            subs[idx] = sub
            save_subscriptions(path, subs)
            return subs
    subs.append(sub)
    save_subscriptions(path, subs)
    return subs


def set_subscription_status(
    path: Path,
    source: str,
    symbol: str,
    model: DataModel,
    status: SubStatus,
    *,
    interval: Interval = Interval.D1,
) -> bool:
    """Transition a subscription to PAUSED, ACTIVE, or RETIRED (UML State 2)."""
    subs = load_subscriptions(path)
    target_key = (source.lower(), symbol, model.value, interval.value)
    changed = False
    for sub in subs:
        if sub.sub_key == target_key:
            sub.status = status
            changed = True
            break
    if changed:
        save_subscriptions(path, subs)
    return changed
