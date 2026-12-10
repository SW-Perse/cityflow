"""The Kafka loop: offsets are committed only after the batch is fully processed."""

import threading

from confluent_kafka import KafkaError, KafkaException

from processor.models import BatchResult, DlqRecord, Inbound
from processor.worker import KafkaDlqPublisher, next_offsets, run, to_inbound


class FakeMessage:
    def __init__(self, partition: int, offset: int, value: bytes = b"{}", error=None) -> None:
        self._p, self._o, self._v, self._e = partition, offset, value, error

    def topic(self) -> str:
        return "parking-events"

    def partition(self) -> int:
        return self._p

    def offset(self) -> int:
        return self._o

    def key(self) -> bytes:
        return b"PERRACHE_01"

    def value(self) -> bytes:
        return self._v

    def error(self):
        return self._e


class FakeError:
    def __init__(self, code: int, fatal: bool = False) -> None:
        self._code, self._fatal = code, fatal

    def code(self) -> int:
        return self._code

    def fatal(self) -> bool:
        return self._fatal

    def __str__(self) -> str:
        return f"error {self._code}"


class FakeConsumer:
    """Returns the scripted polls, then asks the loop to stop."""

    def __init__(self, polls: list[list[FakeMessage]], stop: threading.Event, calls: list) -> None:
        self.polls, self.stop, self.calls = polls, stop, calls
        self.commit_error: Exception | None = None
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.calls.append(("subscribe", topics))

    def consume(self, num_messages: int, timeout: float) -> list[FakeMessage]:
        if not self.polls:
            self.stop.set()
            return []
        return self.polls.pop(0)

    def commit(self, offsets, asynchronous: bool) -> None:
        assert asynchronous is False  # the commit must be synchronous
        self.calls.append(("commit", [(o.partition, o.offset) for o in offsets]))
        if self.commit_error:
            raise self.commit_error

    def close(self) -> None:
        self.closed = True


class FakeProcessor:
    def __init__(self, calls: list) -> None:
        self.calls = calls
        self.fail = False

    def process(self, batch) -> BatchResult:
        self.calls.append(("process", [m.offset for m in batch]))
        if self.fail:
            raise RuntimeError("clickhouse is down")
        return BatchResult(None)  # type: ignore[arg-type]


def run_loop(polls, *, fail=False, commit_error=None):
    from processor.config import Settings

    settings = Settings(
        _env_file=None,
        postgres_db="x",
        postgres_user="x",
        postgres_password="x",
        clickhouse_db="x",
        clickhouse_user="x",
        clickhouse_password="x",
    )
    stop, calls = threading.Event(), []
    consumer = FakeConsumer(polls, stop, calls)
    consumer.commit_error = commit_error
    processor = FakeProcessor(calls)
    processor.fail = fail
    try:
        run(settings, processor, stop, consumer_factory=lambda _: consumer)  # type: ignore[arg-type]
        error = None
    except Exception as exc:
        error = exc
    return calls, consumer, error


def test_offsets_are_committed_after_processing_one_past_the_highest_per_partition() -> None:
    polls = [[FakeMessage(0, 10), FakeMessage(1, 4), FakeMessage(0, 11)]]
    calls, consumer, error = run_loop(polls)

    assert error is None and consumer.closed
    assert [c[0] for c in calls] == ["subscribe", "process", "commit"]  # commit comes last
    assert sorted(calls[2][1]) == [(0, 12), (1, 5)]


def test_nothing_is_committed_when_processing_fails() -> None:
    calls, consumer, error = run_loop([[FakeMessage(0, 0)]], fail=True)
    assert isinstance(error, RuntimeError)
    assert ("process", [0]) in calls
    assert not any(c[0] == "commit" for c in calls)  # Kafka will redeliver the batch
    assert consumer.closed


def test_partition_eof_and_non_fatal_errors_are_skipped_but_fatal_ones_stop() -> None:
    eof = FakeMessage(0, 0, error=FakeError(KafkaError._PARTITION_EOF))
    transient = FakeMessage(0, 0, error=FakeError(-1))
    calls, _, error = run_loop([[eof, transient, FakeMessage(0, 7)]])
    assert error is None
    assert ("process", [7]) in calls

    _, _, error = run_loop([[FakeMessage(0, 0, error=FakeError(-1, fatal=True))]])
    assert isinstance(error, KafkaException)


def test_a_failed_commit_after_a_rebalance_does_not_stop_the_processor() -> None:
    calls, _, error = run_loop(
        [[FakeMessage(0, 0)], [FakeMessage(0, 1)]], commit_error=KafkaException("rebalance")
    )
    assert error is None
    assert [c for c in calls if c[0] == "process"] == [("process", [0]), ("process", [1])]


def test_empty_polls_commit_nothing() -> None:
    calls, _, _ = run_loop([[], []])
    assert not any(c[0] in {"process", "commit"} for c in calls)


def test_next_offsets_and_conversion() -> None:
    batch = [to_inbound(FakeMessage(2, 5)), to_inbound(FakeMessage(2, 9))]  # type: ignore[arg-type]
    assert [(t.partition, t.offset) for t in next_offsets(batch)] == [(2, 10)]


class FakeProducer:
    def __init__(self) -> None:
        self.sent: list[dict] = []

    def produce(self, topic, key, value, headers) -> None:
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": headers})

    def flush(self, timeout: float) -> int:
        return 0


def test_only_rejected_and_quarantined_payloads_are_copied_to_the_dlq_topic() -> None:
    inbound = Inbound("parking-events", 1, 33, b"PERRACHE_01", b"\xff raw")
    result = BatchResult(None)  # type: ignore[arg-type]
    result.dlq = [
        DlqRecord(inbound, "MALFORMED_JSON", "REJECT", "bad", "PERRACHE_01"),
        DlqRecord(inbound, "IMPOSSIBLE_COUNT", "QUARANTINE", "too many", "PERRACHE_01"),
        DlqRecord(inbound, "SUDDEN_DROP", "ANOMALY", "drop", "PERRACHE_01"),
    ]
    producer = FakeProducer()
    KafkaDlqPublisher(producer, "parking-events.dlq", "v1").publish(result)  # type: ignore[arg-type]

    assert [m["headers"]["dlq-reason"] for m in producer.sent] == [
        "MALFORMED_JSON",
        "IMPOSSIBLE_COUNT",
    ]
    first = producer.sent[0]
    assert first["value"] == b"\xff raw"  # replayable byte for byte
    assert first["headers"]["source-offset"] == "33"
    assert first["topic"] == "parking-events.dlq"
