"""Batch pipeline failure behaviour, with fake stores (no Kafka, PostgreSQL or ClickHouse)."""

import pytest
from processor_testkit import NOW, T0, entry, snapshot

from contracts.dlq import DLQReason
from processor.config import Settings
from processor.models import Accepted, BatchResult, DlqRecord, Inbound, ReferenceData, Rejected
from processor.pipeline import BatchProcessor, SystemicFailure

REFERENCE = ReferenceData(frozenset({"PERRACHE_01"}), {"GATE_A_01": ("PERRACHE_01", True)})


class Down(Exception):
    """Stands for a connection problem."""


class Broken(Exception):
    """Stands for a systemic bug such as a wrong SQL statement."""


class Clock:
    def __init__(self) -> None:
        self.now = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class FakeStore:
    retryable = (Down,)
    fatal = (Broken,)

    def __init__(self, calls: list[str]) -> None:
        self.calls = calls
        self.down_times = 0
        self.poison_offsets: set[int] = set()
        self.broken = False
        self.resets = 0
        self.batches: list[list[int]] = []

    def verify_schema(self) -> None:
        pass

    def load_reference(self) -> ReferenceData:
        return REFERENCE

    def reset(self) -> None:
        self.resets += 1

    def apply_batch(self, items, ingested_at) -> BatchResult:
        self.calls.append("postgres")
        if self.down_times:
            self.down_times -= 1
            raise Down()
        if self.broken:
            raise Broken()
        if any(i.inbound.offset in self.poison_offsets for i in items if isinstance(i, Accepted)):
            raise ValueError("value too large")
        self.batches.append([i.inbound.offset for i in items])
        result = BatchResult(ingested_at)
        for item in items:
            if isinstance(item, Rejected):
                result.dlq.append(
                    DlqRecord(item.inbound, item.reason.value, "REJECT", item.detail, None)
                )
            else:
                result.history.append(item.event)
        return result


class FakeHistory:
    retryable = (Down,)

    def __init__(self, calls: list[str]) -> None:
        self.calls = calls
        self.down_times = 0
        self.inserted: list[int] = []

    def insert(self, result: BatchResult) -> None:
        self.calls.append("clickhouse")
        if self.down_times:
            self.down_times -= 1
            raise Down()
        self.inserted.append(len(result.history))

    def reset(self) -> None:
        pass


class FakeDlq:
    def __init__(self, calls: list[str]) -> None:
        self.calls = calls
        self.fail = False
        self.published: list[str] = []

    def publish(self, result: BatchResult) -> None:
        self.calls.append("dlq")
        if self.fail:
            raise RuntimeError("kafka producer is down")
        self.published.extend(r.reason for r in result.dlq)


@pytest.fixture
def rig():
    calls: list[str] = []
    clock = Clock()
    settings = Settings(
        _env_file=None,
        postgres_db="x",
        postgres_user="x",
        postgres_password="x",
        clickhouse_db="x",
        clickhouse_user="x",
        clickhouse_password="x",
        processor_retry_budget_s=10,
        processor_max_isolated_failures=2,
    )
    store, history, dlq = FakeStore(calls), FakeHistory(calls), FakeDlq(calls)
    processor = BatchProcessor(
        settings,
        store,
        history,
        dlq,
        clock=lambda: NOW,
        sleep=clock.sleep,
        monotonic=clock.monotonic,
    )
    return processor, store, history, dlq, calls, clock


def message(offset: int, value: bytes | None = None) -> Inbound:
    body = value if value is not None else entry(1, seq=offset, at=T0).model_dump_json().encode()
    return Inbound("parking-events", 0, offset, b"PERRACHE_01", body)


def test_stores_are_written_in_the_agreed_order(rig) -> None:
    processor, _, history, dlq, calls, _ = rig
    processor.process([message(0), message(1, b"garbage")])
    assert calls == ["postgres", "clickhouse", "dlq"]  # D4: PostgreSQL, ClickHouse, then the copy
    assert history.inserted == [1]  # one batch insert, not one per event
    assert dlq.published == ["MALFORMED_JSON"]


def test_a_malformed_message_does_not_stop_the_batch(rig) -> None:
    processor, store, *_ = rig
    result = processor.process([message(0), message(1, b"{"), message(2)])
    assert store.batches == [[0, 1, 2]]
    assert [r.reason for r in result.dlq] == ["MALFORMED_JSON"]
    assert len(result.history) == 2


def test_connection_errors_are_retried_with_backoff_then_succeed(rig) -> None:
    processor, store, _, _, calls, clock = rig
    store.down_times = 2
    processor.process([message(0)])
    assert calls[:4] == ["postgres", "postgres", "postgres", "clickhouse"]
    assert clock.sleeps == [0.5, 1.0]
    assert store.resets == 2  # reconnects between attempts


def test_an_outage_past_the_budget_raises_so_offsets_are_not_committed(rig) -> None:
    processor, store, history, *_ = rig
    store.down_times = 10**6
    with pytest.raises(Down):
        processor.process([message(0)])
    assert history.inserted == []  # nothing reaches ClickHouse without PostgreSQL


def test_a_clickhouse_outage_after_the_postgres_commit_raises(rig) -> None:
    processor, _, history, dlq, calls, _ = rig
    history.down_times = 10**6
    with pytest.raises(Down):
        processor.process([message(0)])
    assert "dlq" not in calls  # the offset is not committed; Kafka redelivers the batch


def test_a_poison_event_is_isolated_into_the_dlq_and_the_rest_is_applied(rig) -> None:
    processor, store, history, dlq, *_ = rig
    store.poison_offsets = {1}
    result = processor.process([message(0), message(1), message(2)])

    assert [r.reason for r in result.dlq] == ["PROCESSING_ERROR"]
    assert [r.inbound.offset for r in result.dlq] == [1]
    assert "ValueError" in result.dlq[0].detail  # the stack trace is kept
    assert history.inserted == [2]  # offsets 0 and 2 reached history
    assert dlq.published == [DLQReason.PROCESSING_ERROR.value]


def test_too_many_unexpected_failures_in_one_batch_is_systemic(rig) -> None:
    processor, store, *_ = rig
    store.poison_offsets = {0, 1, 2}
    with pytest.raises(SystemicFailure):
        processor.process([message(0), message(1), message(2)])


def test_a_systemic_bug_is_never_converted_into_dlq_rows(rig) -> None:
    processor, store, history, *_ = rig
    store.broken = True
    with pytest.raises(Broken):
        processor.process([message(0), message(1)])
    assert history.inserted == []


def test_a_dlq_topic_failure_does_not_fail_the_batch(rig) -> None:
    processor, _, history, dlq, *_ = rig
    dlq.fail = True
    result = processor.process([message(0, b"garbage")])
    assert len(result.dlq) == 1  # still stored in PostgreSQL, the source of truth


def test_snapshots_and_entries_use_the_same_batch(rig) -> None:
    processor, store, history, *_ = rig
    ok = snapshot(100, seq=5, at=T0).model_dump_json().encode()
    processor.process([message(0), message(1, ok)])
    assert history.inserted == [2]
