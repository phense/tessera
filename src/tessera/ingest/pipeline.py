"""Ingestion pipeline & SubscriptionRunner (UML Sequence 1, EC-01, EC-04, EC-08)."""

from __future__ import annotations

import datetime as dt
import uuid
from dataclasses import dataclass, field

from tessera.adapters.base import (
    Adapter,
    AdapterRegistry,
    FetchSpec,
    HttpRequest,
    ResponseMeta,
)
from tessera.config import TesseraConfig
from tessera.errors import QuotaExceededError, TesseraError, ValidationError
from tessera.ingest.receipts import ReceiptStore
from tessera.ingest.subscriptions import Subscription, load_subscriptions
from tessera.ingest.transport import HttpTransport
from tessera.ingest.validate import validate_daily_bars, validate_series_observations
from tessera.models import (
    CorporateAction,
    DataModel,
    Dataset,
    ParseStatus,
    PriceBasis,
    SubStatus,
    make_dataset_id,
)
from tessera.storage.db import CatalogDB

__all__ = ["IngestPipeline", "RunSummary"]


@dataclass(slots=True)
class RunSummary:
    """Outcome summary of a subscription or ad-hoc ingest run."""

    fetched: int = 0
    skipped_already_fetched: int = 0
    rows_written: int = 0
    corrections: int = 0
    quarantined: int = 0
    empty: int = 0
    deferred: int = 0
    errors: list[str] = field(default_factory=list)


class IngestPipeline:
    """Runs subscriptions end-to-end: quota -> HTTP -> receipt -> parse -> validate -> upsert."""

    def __init__(
        self,
        db: CatalogDB,
        config: TesseraConfig,
        adapters: AdapterRegistry,
        transport: HttpTransport,
    ) -> None:
        self.db = db
        self.config = config
        self.adapters = adapters
        self.transport = transport
        self.receipts = ReceiptStore(config.receipts_dir)

    def _compute_window(
        self, sub: Subscription, ds: Dataset | None, today: dt.date
    ) -> tuple[dt.date | None, dt.date]:
        if ds is not None and ds.last_date is not None:
            lookback = max(0, sub.lookback_days)
            start = ds.last_date - dt.timedelta(days=lookback)
            return start, today
        return sub.history_start, today

    def ingest_raw_response(
        self,
        *,
        adapter: Adapter,
        request: HttpRequest,
        raw_body: bytes,
        http_status: int,
        content_type: str,
        captured_at: dt.datetime,
        ds: Dataset,
        summary: RunSummary,
        dedup_key: str | None = None,
    ) -> None:
        """Persist raw receipt, parse, validate, quarantine, and upsert into warm DB."""
        rid = uuid.uuid4().hex
        rkey = dedup_key or request.effective_key()
        meta = ResponseMeta(
            status_code=http_status,
            content_type=content_type,
            captured_at=captured_at,
            receipt_id=rid,
        )
        parsed = adapter.parse(request, raw_body, meta)

        self.db.upsert_dataset(ds)

        if parsed.empty_confirmed and not parsed.records:
            rcpt = self.receipts.save(
                source=adapter.name,
                endpoint=request.endpoint,
                request_key=rkey,
                raw_body=raw_body,
                http_status=http_status,
                captured_at=captured_at,
                parse_status=ParseStatus.EMPTY,
                receipt_id=rid,
            )
            self.db.record_receipt(rcpt)
            summary.empty += 1
            return

        if ds.model == DataModel.DAILY_BARS:
            valid, bad = validate_daily_bars(
                parsed.records,
                dataset_id=ds.dataset_id,
                receipt_id=rid,
                captured_at=captured_at,
            )
            all_bad = list(parsed.quarantined) + bad
            status = ParseStatus.PARTIAL if all_bad else ParseStatus.OK
            if not valid and all_bad:
                status = ParseStatus.REJECTED
            rcpt = self.receipts.save(
                source=adapter.name,
                endpoint=request.endpoint,
                request_key=rkey,
                raw_body=raw_body,
                http_status=http_status,
                captured_at=captured_at,
                parse_status=status,
                receipt_id=rid,
            )
            self.db.record_receipt(rcpt)
            if all_bad:
                self.db.record_quarantine_rows(all_bad)
                summary.quarantined += len(all_bad)
            if valid:
                changes = self.db.upsert_daily_bars(ds.dataset_id, valid)
                summary.rows_written += len(valid)
                summary.corrections += len(changes)
        elif ds.model == DataModel.SERIES_OBSERVATIONS:
            valid, bad = validate_series_observations(
                parsed.records,
                dataset_id=ds.dataset_id,
                receipt_id=rid,
                captured_at=captured_at,
            )
            all_bad = list(parsed.quarantined) + bad
            status = ParseStatus.PARTIAL if all_bad else ParseStatus.OK
            rcpt = self.receipts.save(
                source=adapter.name,
                endpoint=request.endpoint,
                request_key=rkey,
                raw_body=raw_body,
                http_status=http_status,
                captured_at=captured_at,
                parse_status=status,
                receipt_id=rid,
            )
            self.db.record_receipt(rcpt)
            if all_bad:
                self.db.record_quarantine_rows(all_bad)
                summary.quarantined += len(all_bad)
            if valid:
                changes = self.db.upsert_series_observations(ds.dataset_id, valid)
                summary.rows_written += len(valid)
                summary.corrections += len(changes)
        elif ds.model == DataModel.CORPORATE_ACTIONS:
            rcpt = self.receipts.save(
                source=adapter.name,
                endpoint=request.endpoint,
                request_key=rkey,
                raw_body=raw_body,
                http_status=http_status,
                captured_at=captured_at,
                parse_status=ParseStatus.PARTIAL if parsed.quarantined else ParseStatus.OK,
                receipt_id=rid,
            )
            self.db.record_receipt(rcpt)
            if parsed.quarantined:
                self.db.record_quarantine_rows(parsed.quarantined)
                summary.quarantined += len(parsed.quarantined)
            actions = [
                CorporateAction(
                    dataset_id=ds.dataset_id,
                    event_key=str(r["event_key"]),
                    action_type=str(r["action_type"]),
                    ex_date=r["ex_date"]
                    if isinstance(r["ex_date"], dt.date)
                    else dt.date.fromisoformat(str(r["ex_date"])),
                    ratio_num=r.get("ratio_num"),
                    ratio_den=r.get("ratio_den"),
                    cash_amount=r.get("cash_amount"),
                    currency=r.get("currency"),
                    declaration_date=r.get("declaration_date"),
                    pay_date=r.get("pay_date"),
                    receipt_id=rid,
                    captured_at=captured_at,
                )
                for r in parsed.records
            ]
            if actions:
                changes = self.db.upsert_corporate_actions(ds.dataset_id, actions)
                summary.rows_written += len(actions)
                summary.corrections += len(changes)
        elif ds.model == DataModel.FUNDAMENTALS:
            rcpt = self.receipts.save(
                source=adapter.name,
                endpoint=request.endpoint,
                request_key=rkey,
                raw_body=raw_body,
                http_status=http_status,
                captured_at=captured_at,
                parse_status=ParseStatus.PARTIAL if parsed.quarantined else ParseStatus.OK,
                receipt_id=rid,
            )
            self.db.record_receipt(rcpt)
            if parsed.quarantined:
                self.db.record_quarantine_rows(parsed.quarantined)
                summary.quarantined += len(parsed.quarantined)
            if parsed.records:
                written = self.db.upsert_fundamentals(ds.dataset_id, parsed.records, receipt_id=rid)
                summary.rows_written += written
        elif ds.model == DataModel.LISTINGS:
            rcpt = self.receipts.save(
                source=adapter.name,
                endpoint=request.endpoint,
                request_key=rkey,
                raw_body=raw_body,
                http_status=http_status,
                captured_at=captured_at,
                parse_status=ParseStatus.PARTIAL if parsed.quarantined else ParseStatus.OK,
                receipt_id=rid,
            )
            self.db.record_receipt(rcpt)
            if parsed.quarantined:
                self.db.record_quarantine_rows(parsed.quarantined)
                summary.quarantined += len(parsed.quarantined)
            if parsed.records:
                written = self.db.upsert_listings(ds.dataset_id, parsed.records, receipt_id=rid)
                summary.rows_written += written
        else:
            raise ValidationError(f"Unsupported ingestion model: {ds.model.value}")

    def run_subscriptions(
        self,
        *,
        source_filter: str | None = None,
        now_utc: dt.datetime | None = None,
    ) -> RunSummary:
        """Execute all active subscriptions from subscriptions.toml (UML Sequence 1)."""
        now = (now_utc or dt.datetime.now(dt.UTC)).astimezone(dt.UTC)
        today = now.date()
        summary = RunSummary()

        subs = load_subscriptions(self.config.subscriptions_path)
        for sub in subs:
            if sub.status != SubStatus.ACTIVE:
                continue
            if source_filter and sub.source != source_filter.lower():
                continue

            try:
                adapter = self.adapters.get(sub.source)
            except Exception as exc:
                summary.errors.append(f"{sub.source}:{sub.symbol}: {exc}")
                continue

            ds_id = make_dataset_id(
                sub.source, sub.model, sub.interval, sub.asset_class, sub.symbol
            )
            existing_ds = self.db.get_dataset(ds_id)
            ds = existing_ds or Dataset(
                dataset_id=ds_id,
                source=sub.source,
                symbol=sub.symbol,
                asset_class=sub.asset_class,
                model=sub.model,
                interval=sub.interval,
                basis=PriceBasis.RAW if sub.model == DataModel.DAILY_BARS else PriceBasis.NONE,
                calendar=sub.calendar,
                pin_warm=sub.pin_warm,
            )

            start, end = self._compute_window(sub, existing_ds, today)
            spec = FetchSpec(
                symbol=sub.symbol,
                model=sub.model,
                interval=sub.interval,
                asset_class=sub.asset_class,
                start=start,
                end=end,
            )
            try:
                queue = list(adapter.build_requests(spec))
            except TesseraError as exc:
                summary.errors.append(f"{sub.source}:{sub.symbol}: {exc}")
                continue

            while queue:
                req = queue.pop(0)
                req_key = (
                    f"{ds.dataset_id}:{req.endpoint}:{req.request_key}"
                    if req.request_key
                    else f"{ds.dataset_id}:{req.endpoint}"
                )
                if self.db.was_fetched_on_day(adapter.name, req.endpoint, req_key, today):
                    summary.skipped_already_fetched += 1
                    continue

                try:
                    self.db.reserve_quota(
                        adapter.name,
                        req.cost_units,
                        daily_limit=adapter.rate_limits.units_per_day,
                        per_minute_limit=adapter.rate_limits.requests_per_minute,
                        reset_tz=adapter.rate_limits.quota_reset_tz,
                        now_utc=now,
                    )
                except QuotaExceededError:
                    summary.deferred += 1
                    break

                try:
                    resp = self.transport.send(req, credential_env=adapter.credential_env)
                    summary.fetched += 1
                    self.ingest_raw_response(
                        adapter=adapter,
                        request=req,
                        raw_body=resp.body,
                        http_status=resp.status_code,
                        content_type=resp.content_type,
                        captured_at=now,
                        ds=ds,
                        summary=summary,
                        dedup_key=req_key,
                    )
                except Exception as exc:
                    summary.errors.append(f"{ds_id} ({req.endpoint}): {exc}")

        return summary
