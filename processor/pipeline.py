"""The batch pipeline: classify -> PostgreSQL transaction -> ClickHouse insert -> DLQ copy.

Offsets are committed by the caller only after process() returns, which is the last step of
plan D4. Anything that raises out of process() means "do not commit": Kafka redelivers.
"""

import time
import traceback
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from typing import Protocol

import structlog

from contracts.dlq import DLQReason

from .classify import classify, clean_text
from .config import Settings
from .models import BatchResult, Inbound, Item, ReferenceData, Rejected

log = structlog.get_logger("processor")


class SystemicFailure(Exception):
    """Too many events failed for unexpected reasons: this is a bug or an outage, not bad data."""


class Store(Protocol):
    retryable: tuple[type[BaseException], ...]
    fatal: tuple[type[BaseException], ...]

    def verify_schema(self) -> None: ...
    def load_reference(self) -> ReferenceData: ...
    def apply_batch(self, items: list[Item], ingested_at: datetime) -> BatchResult: ...
    def reset(self) -> None: ...


class History(Protocol):
    retryable: tuple[type[BaseException], ...]

    def insert(self, result: BatchResult) -> None: ...
    def reset(self) -> None: ...


class DlqPublisher(Protocol):
    def publish(self, result: BatchResult) -> None: ...


def _utcnow() -> datetime:
    return datetime.now(UTC)


class BatchProcessor:
    def __init__(
        self,
        settings: Settings,
        store: Store,
        history: History,
        dlq: DlqPublisher,
        *,
        clock: Callable[[], datetime] = _utcnow,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self._settings = settings
        self._store = store
        self._history = history
        self._dlq = dlq
        self._clock = clock
        self._sleep = sleep
        self._monotonic = monotonic
        self._reference: ReferenceData | None = None
        self._reference_loaded_at = 0.0

    def start(self) -> None:
        self._retry("postgres_schema", self._store.verify_schema, self._store)
        self._current_reference(force=True)

    def process(self, messages: Sequence[Inbound]) -> BatchResult:
        started = self._monotonic()
        ingested_at = self._clock()
        reference = self._current_reference()
        items = [
            classify(
                message,
                reference,
                ingested_at,
                future_skew_s=self._settings.processor_future_skew_s,
            )
            for message in messages
        ]

        result = self._apply(items, ingested_at)

        if result.history or result.anomalies:
            self._retry("clickhouse_insert", lambda: self._history.insert(result), self._history)
        self._publish_dlq(result)
        self._log(result, len(messages), self._monotonic() - started)
        return result

    # ----- reference ------------------------------------------------------------------

    def _current_reference(self, *, force: bool = False) -> ReferenceData:
        age = self._monotonic() - self._reference_loaded_at
        if force or self._reference is None or age > self._settings.processor_reference_ttl_s:
            self._reference = self._retry("load_reference", self._store.load_reference, self._store)
            self._reference_loaded_at = self._monotonic()
        return self._reference

    # ----- PostgreSQL with isolation of poison events ----------------------------------

    def _apply(self, items: list[Item], ingested_at: datetime) -> BatchResult:
        try:
            return self._retry(
                "postgres_batch", lambda: self._store.apply_batch(items, ingested_at), self._store
            )
        except (*self._store.retryable, *self._store.fatal):
            raise  # outage or systemic bug: never turn it into DLQ rows
        except Exception as error:
            log.error("batch_failed_isolating_events", error=repr(error), messages=len(items))
            return self._isolate(items, ingested_at)

    def _isolate(self, items: list[Item], ingested_at: datetime) -> BatchResult:
        """Replay the batch one event per transaction so a poison event cannot block the rest."""
        combined = BatchResult(ingested_at)
        failures = 0
        for item in items:
            try:
                combined.merge(self._apply_single(item, ingested_at))
            except (*self._store.retryable, *self._store.fatal):
                raise
            except Exception:
                failures += 1
                if failures > self._settings.processor_max_isolated_failures:
                    raise SystemicFailure(
                        f"more than {self._settings.processor_max_isolated_failures} events in one "
                        "batch failed unexpectedly"
                    ) from None
                detail = clean_text(traceback.format_exc())
                log.error(
                    "event_failed_processing",
                    partition=item.inbound.partition,
                    offset=item.inbound.offset,
                )
                rejected = Rejected(item.inbound, DLQReason.PROCESSING_ERROR, detail, None)
                combined.merge(self._apply_single(rejected, ingested_at))
        return combined

    def _apply_single(self, item: Item, ingested_at: datetime) -> BatchResult:
        return self._retry(
            "postgres_event", lambda: self._store.apply_batch([item], ingested_at), self._store
        )

    # ----- DLQ copy and logging --------------------------------------------------------

    def _publish_dlq(self, result: BatchResult) -> None:
        # PostgreSQL dlq_events is the source of truth; the Kafka copy is best effort.
        try:
            self._dlq.publish(result)
        except Exception as error:
            log.error("dlq_publish_failed", error=repr(error), records=len(result.dlq))

    def _log(self, result: BatchResult, messages: int, seconds: float) -> None:
        for outcome in result.outcomes:
            # Healthy events are DEBUG (set PROCESSOR_LOG_LEVEL=DEBUG for one line per event);
            # duplicates, rejects, quarantines and anomalies are always INFO.
            emit = log.debug if outcome.outcome == "APPLIED" else log.info
            emit(
                "event",
                partition=outcome.partition,
                offset=outcome.offset,
                event_id=outcome.event_id,
                parking_id=outcome.parking_id,
                outcome=outcome.outcome,
                reason=outcome.reason,
            )
        log.info(
            "batch",
            messages=messages,
            history_rows=len(result.history),
            anomaly_rows=len(result.anomalies),
            dlq_rows=len(result.dlq),
            duration_ms=round(seconds * 1000),
            **{key.replace(".", "_"): count for key, count in sorted(result.stats.items())},
        )

    # ----- retry -----------------------------------------------------------------------

    def _retry[T](self, label: str, operation: Callable[[], T], component) -> T:
        deadline = self._monotonic() + self._settings.processor_retry_budget_s
        delay = 0.5
        while True:
            try:
                return operation()
            except component.retryable as error:
                component.reset()
                if self._monotonic() + delay >= deadline:
                    log.error("retry_budget_exhausted", operation=label, error=repr(error))
                    raise
                log.warning("retrying", operation=label, error=repr(error), delay_s=delay)
                self._sleep(delay)
                delay = min(delay * 2, 10.0)
