"""Kafka shell around BatchProcessor: consume a batch, process it, commit offsets last."""

import threading
from collections.abc import Callable

import structlog
from confluent_kafka import Consumer, KafkaError, KafkaException, Message, Producer, TopicPartition

from .config import Settings
from .models import BatchResult, Inbound
from .pipeline import BatchProcessor

log = structlog.get_logger("processor")

# Only unusable or suspicious payloads are copied to the DLQ topic: IGNORE and ANOMALY events
# are valid history and stay in PostgreSQL/ClickHouse.
DLQ_TOPIC_OUTCOMES = {"REJECT", "QUARANTINE"}


class KafkaDlqPublisher:
    """Copies rejected and quarantined payloads to parking-events.dlq, byte for byte.

    The raw payload is the message value, so replay is just re-publishing it to parking-events.
    The reason and the original Kafka coordinates travel in headers.
    """

    def __init__(self, producer: Producer, topic: str, version: str) -> None:
        self._producer = producer
        self._topic = topic
        self._version = version

    def publish(self, result: BatchResult) -> None:
        records = [r for r in result.dlq if r.outcome in DLQ_TOPIC_OUTCOMES]
        for record in records:
            self._producer.produce(
                self._topic,
                key=record.parking_id.encode("utf-8") if record.parking_id else None,
                value=record.inbound.value or b"",
                headers={
                    "dlq-reason": record.reason,
                    "dlq-outcome": record.outcome,
                    "dlq-detail": record.detail[:500],
                    "source-topic": record.inbound.topic,
                    "source-partition": str(record.inbound.partition),
                    "source-offset": str(record.inbound.offset),
                    "processor-version": self._version,
                },
            )
        if records:
            pending = self._producer.flush(10)
            if pending:
                log.error("dlq_flush_incomplete", pending=pending)


def to_inbound(message: Message) -> Inbound:
    return Inbound(
        topic=message.topic(),
        partition=message.partition(),
        offset=message.offset(),
        key=message.key(),
        value=message.value(),
    )


def next_offsets(batch: list[Inbound]) -> list[TopicPartition]:
    """The position to resume from, per partition: last offset in the batch + 1."""
    highest: dict[tuple[str, int], int] = {}
    for message in batch:
        key = (message.topic, message.partition)
        highest[key] = max(highest.get(key, -1), message.offset)
    return [
        TopicPartition(topic, partition, offset + 1)
        for (topic, partition), offset in highest.items()
    ]


def build_consumer(settings: Settings) -> Consumer:
    return Consumer(
        {
            "bootstrap.servers": settings.bootstrap_servers,
            "group.id": settings.processor_group_id,
            "enable.auto.commit": False,  # offsets are committed manually, after both stores
            "auto.offset.reset": "earliest",
            "max.poll.interval.ms": 300_000,
        }
    )


def run(
    settings: Settings,
    processor: BatchProcessor,
    stop: threading.Event,
    *,
    consumer_factory: Callable[[Settings], Consumer] = build_consumer,
) -> None:
    consumer = consumer_factory(settings)
    consumer.subscribe([settings.processor_topic])
    log.info("processor_started", topic=settings.processor_topic, group=settings.processor_group_id)
    try:
        while not stop.is_set():
            messages = consumer.consume(
                num_messages=settings.processor_batch_size,
                timeout=settings.processor_batch_timeout_s,
            )
            batch: list[Inbound] = []
            for message in messages:
                error = message.error()
                if error is None:
                    batch.append(to_inbound(message))
                elif error.code() == KafkaError._PARTITION_EOF:
                    continue
                elif error.fatal():
                    raise KafkaException(error)
                else:
                    log.warning("kafka_consume_error", error=str(error))
            if not batch:
                continue

            processor.process(batch)

            try:
                consumer.commit(offsets=next_offsets(batch), asynchronous=False)
            except KafkaException as error:
                # Typically a rebalance. The batch is already stored; redelivery is a harmless
                # duplicate because PostgreSQL deduplicates on event_id.
                log.warning("offset_commit_failed", error=str(error))
    finally:
        consumer.close()
        log.info("processor_stopped")
