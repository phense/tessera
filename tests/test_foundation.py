"""Tests for Tessera v0.5 foundation: models, split math, calendars, config, secrets."""

from __future__ import annotations

import datetime as dt
from decimal import Decimal
from fractions import Fraction
from pathlib import Path

import pyarrow as pa
import pytest

from tessera.calendars import CalendarRegistry
from tessera.config import SecretRedactor, init_home, load_config, probe_path_accessible
from tessera.errors import ArchiveOfflineError, ConfigError, ValidationError
from tessera.models import (
    AssetClass,
    CorporateAction,
    DataModel,
    Interval,
    Ratio,
    apply_split_adjustments,
    make_dataset_id,
    normalize_decimal,
    parse_ratio,
    split_factor,
)
from tessera.models.schemas import DAILY_BARS_SCHEMA


class TestDatasetIdentity:
    """EC-06: Cash indexes, ETFs, futures, and options must never collide."""

    def test_distinct_asset_classes_produce_distinct_ids(self) -> None:
        cash = make_dataset_id(
            "eodhd", DataModel.DAILY_BARS, Interval.D1, AssetClass.CASH_INDEX, "SPX"
        )
        etf = make_dataset_id("eodhd", DataModel.DAILY_BARS, Interval.D1, AssetClass.ETF, "SPY")
        opt_2m = make_dataset_id(
            "massive", DataModel.OPTION_CHAINS, Interval.M2, AssetClass.OPTION, "SPX"
        )
        opt_eod = make_dataset_id(
            "massive", DataModel.OPTION_CHAINS, Interval.EOD, AssetClass.OPTION, "SPX"
        )
        assert len({cash, etf, opt_2m, opt_eod}) == 4
        assert cash == "eodhd:daily_bars:1d:cash_index:SPX"
        assert opt_2m == "massive:option_chains:2min:option:SPX"


class TestDecimalAndRatios:
    """EC-02 & EC-13: Exact Decimal parsing, reduced ratios, no float drift."""

    def test_normalize_decimal_canonicalizes_equivalent_forms(self) -> None:
        assert normalize_decimal("1.0500") == "1.05"
        assert normalize_decimal("+2.50E+1") == "25"
        assert normalize_decimal("-0.00") == "0"
        assert normalize_decimal(Decimal("0.0010")) == "0.001"
        with pytest.raises(ValidationError):
            normalize_decimal("NaN")
        with pytest.raises(ValidationError):
            normalize_decimal("1E999999")

    def test_parse_ratio_reduces_exact_fractions(self) -> None:
        assert parse_ratio("1.05") == Ratio(21, 20)
        assert parse_ratio("10", "1") == Ratio(10, 1)
        assert parse_ratio("1", "5") == Ratio(1, 5)
        assert split_factor([Ratio(10, 1), Ratio(3, 2)]) == Fraction(15, 1)

    @pytest.mark.parametrize(
        "bad_new,bad_old", [("0", "1"), ("-2", "1"), ("NaN", "1"), ("1", "0"), ("abc", "1")]
    )
    def test_parse_ratio_rejects_invalid_terms(self, bad_new: str, bad_old: str) -> None:
        with pytest.raises(ValidationError):
            parse_ratio(bad_new, bad_old)

    def test_parse_ratio_rejects_float_and_bool(self) -> None:
        with pytest.raises(ValidationError):
            parse_ratio(1.5)  # type: ignore[arg-type]
        with pytest.raises(ValidationError):
            parse_ratio(True)  # type: ignore[arg-type]


class TestSplitAdjustments:
    """EC-02: Exact split-only views without double-adjusting provider-adjusted volume."""

    def _bars_table(self, *, volume_split_adjusted: bool, captured_at: dt.datetime) -> pa.Table:
        return pa.table(
            {
                "session": [dt.date(2024, 6, 7), dt.date(2024, 6, 10)],
                "open": [1200.0, 120.0],
                "high": [1220.0, 122.0],
                "low": [1190.0, 119.0],
                "close": [1208.8, 121.79],
                "volume": [40_000_000.0, 35_000_000.0],
                "adjusted_close": [120.88, 121.79],
                "volume_split_adjusted": [volume_split_adjusted, volume_split_adjusted],
                "receipt_id": ["rcpt-1", "rcpt-1"],
                "captured_at": [captured_at, captured_at],
            },
            schema=DAILY_BARS_SCHEMA,
        )

    def test_forward_split_raw_volume_adjusts_ohlc_and_volume(self) -> None:
        table = self._bars_table(
            volume_split_adjusted=False,
            captured_at=dt.datetime(2024, 6, 11, 6, 0, tzinfo=dt.UTC),
        )
        split = CorporateAction(
            dataset_id="eodhd:corporate_actions:event:equity:NVDA.US",
            event_key="split:2024-06-10:10/1",
            action_type="split",
            ex_date=dt.date(2024, 6, 10),
            ratio_num=10,
            ratio_den=1,
            receipt_id="rcpt-split-nvda",
        )
        adjusted, applied = apply_split_adjustments(table, [split])
        rows = adjusted.to_pylist()
        # Pre-split row (June 7) divided by 10, volume multiplied by 10
        assert rows[0]["open"] == pytest.approx(120.0)
        assert rows[0]["close"] == pytest.approx(120.88)
        assert rows[0]["volume"] == pytest.approx(400_000_000.0)
        # Post-split row (June 10) unchanged
        assert rows[1]["open"] == pytest.approx(120.0)
        assert rows[1]["volume"] == pytest.approx(35_000_000.0)
        assert len(applied) == 1
        assert applied[0].receipt_id == "rcpt-split-nvda"
        assert applied[0].ratio == Ratio(10, 1)

    def test_provider_already_split_adjusted_volume_is_not_double_adjusted(self) -> None:
        # EODHD captured on 2024-06-11 already adjusted historical volume for the 2024-06-10 split
        table = self._bars_table(
            volume_split_adjusted=True,
            captured_at=dt.datetime(2024, 6, 11, 6, 0, tzinfo=dt.UTC),
        )
        old_split = CorporateAction(
            dataset_id="eodhd:corporate_actions:event:equity:NVDA.US",
            event_key="split:2024-06-10:10/1",
            action_type="split",
            ex_date=dt.date(2024, 6, 10),
            ratio_num=10,
            ratio_den=1,
            receipt_id="rcpt-split-1",
        )
        # A later split after capture DOES need to adjust volume too
        newer_split = CorporateAction(
            dataset_id="eodhd:corporate_actions:event:equity:NVDA.US",
            event_key="split:2024-07-01:2/1",
            action_type="split",
            ex_date=dt.date(2024, 7, 1),
            ratio_num=2,
            ratio_den=1,
            receipt_id="rcpt-split-2",
        )
        adjusted, applied = apply_split_adjustments(table, [old_split, newer_split])
        rows = adjusted.to_pylist()
        # June 7 OHLC adjusted by 10 * 2 = 20; volume adjusted ONLY by newer_split (x2, not x20!)
        assert rows[0]["open"] == pytest.approx(60.0)
        assert rows[0]["volume"] == pytest.approx(80_000_000.0)
        # June 10 OHLC adjusted by 2; volume adjusted by 2
        assert rows[1]["open"] == pytest.approx(60.0)
        assert rows[1]["volume"] == pytest.approx(70_000_000.0)
        assert len(applied) == 2


class TestExchangeCalendars:
    """EC-05: Holidays, early closes, minute counts, and DST-safe UTC settlement."""

    def test_xnys_and_xetr_holidays_and_early_closes(self) -> None:
        reg = CalendarRegistry.default()
        xnys = reg.get("XNYS")
        xetr = reg.get("XETR")

        # July 4, 2024: US closed, Xetra open
        assert not xnys.is_session(dt.date(2024, 7, 4))
        assert xetr.is_session(dt.date(2024, 7, 4))
        # May 1, 2024: Xetra closed, US open
        assert not xetr.is_session(dt.date(2024, 5, 1))
        assert xnys.is_session(dt.date(2024, 5, 1))

        # Black Friday 2024-11-29 is an early close (13:00 ET = 210 minutes)
        assert xnys.session_minutes(dt.date(2024, 11, 29)) == 210
        assert xnys.session_minutes(dt.date(2024, 11, 27)) == 390

    def test_latest_completed_uses_utc_across_dst_transition(self) -> None:
        xnys = CalendarRegistry.default().get("XNYS")
        # 2024-03-08 (Fri, EST = UTC-5): close 16:00 EST = 21:00 UTC.
        # With 1h settle_delay -> settles at 22:00 UTC.
        before_settle = dt.datetime(2024, 3, 8, 21, 59, tzinfo=dt.UTC)
        at_settle = dt.datetime(2024, 3, 8, 22, 0, tzinfo=dt.UTC)
        assert xnys.latest_completed(before_settle, settle_delay=dt.timedelta(hours=1)) == dt.date(
            2024, 3, 7
        )
        assert xnys.latest_completed(at_settle, settle_delay=dt.timedelta(hours=1)) == dt.date(
            2024, 3, 8
        )

        # 2024-03-11 (Mon, EDT = UTC-4 after spring-forward): close 16:00 EDT = 20:00 UTC.
        # With 1h settle_delay -> settles at 21:00 UTC.
        assert xnys.latest_completed(
            dt.datetime(2024, 3, 11, 20, 59, tzinfo=dt.UTC), settle_delay=dt.timedelta(hours=1)
        ) == dt.date(2024, 3, 8)
        assert xnys.latest_completed(
            dt.datetime(2024, 3, 11, 21, 0, tzinfo=dt.UTC), settle_delay=dt.timedelta(hours=1)
        ) == dt.date(2024, 3, 11)

    def test_missing_sessions_reports_exact_gaps(self) -> None:
        xnys = CalendarRegistry.default().get("XNYS")
        observed = {dt.date(2024, 7, 1), dt.date(2024, 7, 2), dt.date(2024, 7, 5)}
        # July 3 is an expected trading session (early close); July 4 is a holiday
        missing = xnys.missing_sessions(dt.date(2024, 7, 1), dt.date(2024, 7, 5), observed)
        assert missing == [dt.date(2024, 7, 3)]


class TestConfigAndSecrets:
    """EC-09 & EC-10: Config bootstrap, secret redaction, bounded mount probe."""

    def test_init_and_load_config_roundtrip(self, tmp_path: Path) -> None:
        home = tmp_path / "tessera_home"
        archive = tmp_path / "archive"
        init_home(home, archive_root=archive)
        assert (home / "config.toml").is_file()
        assert (home / "subscriptions.toml").is_file()
        loaded = load_config(home)
        assert loaded.data_home == home.resolve()
        assert loaded.archive_root == archive.resolve()
        assert loaded.tiering.archive_after_days == 90

    def test_load_config_rejects_missing_home(self, tmp_path: Path) -> None:
        with pytest.raises(ConfigError):
            load_config(tmp_path / "does-not-exist")

    def test_secret_redactor_scrubs_registered_values(self) -> None:
        redactor = SecretRedactor()
        redactor.register("super-secret-token-12345")
        msg = "GET https://api.example.com/eod?api_token=super-secret-token-12345 failed"
        assert "super-secret-token-12345" not in redactor.redact(msg)
        assert "[REDACTED]" in redactor.redact(msg)

    def test_probe_path_accessible(self, tmp_path: Path) -> None:
        assert probe_path_accessible(tmp_path, timeout_s=1.0) is True
        with pytest.raises(ArchiveOfflineError):
            probe_path_accessible(tmp_path / "nonexistent-mount", timeout_s=1.0)
