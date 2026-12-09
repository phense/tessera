"""Lightweight exchange calendars backed by bundled sessions.json (EC-05).

All settlement and cutoff arithmetic runs strictly in UTC to avoid DST wall-clock drift.
"""

from __future__ import annotations

import datetime as dt
import json
from collections.abc import Iterable
from dataclasses import dataclass
from importlib import resources
from zoneinfo import ZoneInfo

__all__ = ["CalendarRegistry", "ExchangeCalendar"]


def _parse_hhmm(value: str) -> dt.time:
    hh, mm = value.split(":")
    return dt.time(int(hh), int(mm))


@dataclass(frozen=True, slots=True)
class _HourBand:
    valid_from: dt.date
    open_time: dt.time
    close_time: dt.time


class ExchangeCalendar:
    """One exchange trading calendar (e.g., XNYS or XETR)."""

    def __init__(
        self,
        code: str,
        zone_name: str,
        first_session: dt.date,
        horizon: dt.date,
        closed_weekdays: frozenset[dt.date],
        early_closes: dict[dt.date, dt.time],
        hours: tuple[_HourBand, ...],
    ) -> None:
        self.code = code
        self.zone = ZoneInfo(zone_name)
        self.first_session = first_session
        self.horizon = horizon
        self._closed = closed_weekdays
        self._early_closes = early_closes
        self._hours = tuple(sorted(hours, key=lambda b: b.valid_from))

    def is_session(self, day: dt.date) -> bool:
        """Return True if ``day`` is a scheduled trading day."""
        if day.weekday() >= 5:
            return False
        return day not in self._closed

    def _band_for(self, day: dt.date) -> _HourBand:
        chosen = self._hours[0]
        for band in self._hours:
            if band.valid_from <= day:
                chosen = band
            else:
                break
        return chosen

    def open_utc(self, day: dt.date) -> dt.datetime:
        """Regular session open instant in UTC."""
        band = self._band_for(day)
        local = dt.datetime.combine(day, band.open_time, tzinfo=self.zone)
        return local.astimezone(dt.UTC)

    def close_utc(self, day: dt.date) -> dt.datetime:
        """Session close instant in UTC (accounts for early closes and DST)."""
        close_t = self._early_closes.get(day, self._band_for(day).close_time)
        local = dt.datetime.combine(day, close_t, tzinfo=self.zone)
        return local.astimezone(dt.UTC)

    def session_minutes(self, day: dt.date) -> int:
        """Expected regular-session minute bars (e.g., 390 normal / 210 early close on XNYS)."""
        if not self.is_session(day):
            return 0
        delta = self.close_utc(day) - self.open_utc(day)
        return int(delta.total_seconds() // 60)

    def expected_sessions(self, start: dt.date, end: dt.date) -> list[dt.date]:
        """Inclusive list of all trading sessions in ``[start, end]``."""
        if end < start:
            return []
        out: list[dt.date] = []
        cur = start
        one_day = dt.timedelta(days=1)
        while cur <= end:
            if self.is_session(cur):
                out.append(cur)
            cur += one_day
        return out

    def missing_sessions(
        self, start: dt.date, end: dt.date, observed: Iterable[dt.date]
    ) -> list[dt.date]:
        """Return expected sessions in ``[start, end]`` absent from ``observed``."""
        obs_set = set(observed)
        return [d for d in self.expected_sessions(start, end) if d not in obs_set]

    def latest_completed(
        self,
        at: dt.datetime,
        *,
        settle_delay: dt.timedelta = dt.timedelta(0),
    ) -> dt.date:
        """Latest trading session whose UTC close + settle_delay <= at (DST-safe, EC-05)."""
        if at.tzinfo is None:
            raise ValueError("latest_completed requires a timezone-aware datetime")
        at_utc = at.astimezone(dt.UTC)
        cur = at_utc.astimezone(self.zone).date()
        one_day = dt.timedelta(days=1)
        for _ in range(30):
            if self.is_session(cur) and self.close_utc(cur) + settle_delay <= at_utc:
                return cur
            cur -= one_day
        raise LookupError(f"No completed session found for {self.code} before {at_utc.isoformat()}")


class CalendarRegistry:
    """Registry of bundled exchange calendars loaded once from sessions.json."""

    _default: CalendarRegistry | None = None

    def __init__(self, calendars: dict[str, ExchangeCalendar], version: str) -> None:
        self._calendars = calendars
        self.version = version

    @classmethod
    def default(cls) -> CalendarRegistry:
        """Load and cache the bundled calendar snapshot."""
        if cls._default is None:
            raw_text = (
                resources.files("tessera.calendars")
                .joinpath("sessions.json")
                .read_text(encoding="utf-8")
            )
            payload = json.loads(raw_text)
            cals: dict[str, ExchangeCalendar] = {}
            for code, entry in payload["calendars"].items():
                cals[code.upper()] = ExchangeCalendar(
                    code=code.upper(),
                    zone_name=entry["zone"],
                    first_session=dt.date.fromisoformat(entry["first_session"]),
                    horizon=dt.date.fromisoformat(entry["horizon"]),
                    closed_weekdays=frozenset(
                        dt.date.fromisoformat(d) for d in entry["closed_weekdays"]
                    ),
                    early_closes={
                        dt.date.fromisoformat(d): _parse_hhmm(t)
                        for d, t in entry.get("early_closes", {}).items()
                    },
                    hours=tuple(
                        _HourBand(
                            valid_from=dt.date.fromisoformat(h["from"]),
                            open_time=_parse_hhmm(h["open"]),
                            close_time=_parse_hhmm(h["close"]),
                        )
                        for h in entry["hours"]
                    ),
                )
            cls._default = cls(cals, version=str(payload.get("version", "unknown")))
        return cls._default

    def get(self, code: str) -> ExchangeCalendar:
        """Return the calendar for MIC ``code`` (e.g. XNYS, XETR)."""
        key = code.strip().upper()
        if key not in self._calendars:
            known = ", ".join(sorted(self._calendars))
            raise LookupError(f"Unknown exchange calendar {code!r} (available: {known})")
        return self._calendars[key]

    @property
    def codes(self) -> tuple[str, ...]:
        return tuple(sorted(self._calendars))
