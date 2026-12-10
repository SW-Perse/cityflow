"""Run the processor: `uv run python -m processor`."""

import logging
import signal
import sys
import threading

import structlog
from confluent_kafka import Producer

from .config import Settings
from .history import ClickHouseHistory
from .pipeline import BatchProcessor
from .store import PROCESSOR_VERSION, PostgresStore
from .worker import KafkaDlqPublisher, run


def configure_logging(level: str) -> None:
    numeric = logging.getLevelNamesMapping().get(level.upper(), logging.INFO)
    structlog.configure(
        processors=[
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(numeric),
        logger_factory=structlog.PrintLoggerFactory(sys.stdout),
    )


def main() -> int:
    settings = Settings()
    configure_logging(settings.processor_log_level)

    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())

    store = PostgresStore(settings.postgres_dsn, settings.thresholds)
    history = ClickHouseHistory(settings)
    producer = Producer({"bootstrap.servers": settings.bootstrap_servers})
    dlq = KafkaDlqPublisher(producer, settings.processor_dlq_topic, PROCESSOR_VERSION)
    processor = BatchProcessor(settings, store, history, dlq)
    try:
        processor.start()
        run(settings, processor, stop)
    finally:
        store.close()
        history.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
