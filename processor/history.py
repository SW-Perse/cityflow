"""ClickHouse stage: one batch insert per processed batch (plan D4, D5)."""

from collections.abc import Iterator
from datetime import datetime

import clickhouse_connect
from clickhouse_connect.driver.client import Client

from .config import Settings
from .models import BatchResult

SENSOR_COLUMNS = [
    "schema_version",
    "event_id",
    "event_time",
    "parking_id",
    "sensor_id",
    "event_type",
    "vehicle_delta",
    "reported_occupancy",
    "sensor_status",
    "ingested_at",
]
ANOMALY_COLUMNS = [
    "event_time",
    "detected_at",
    "parking_id",
    "sensor_id",
    "event_id",
    "anomaly_type",
    "severity",
    "details",
]


class ClickHouseHistory:
    """Writes accepted events and anomalies. Re-inserting the same event is harmless because
    both tables are ReplacingMergeTree keyed by event identity; strict dedup is PostgreSQL's job."""

    # Data is bounded before it gets here (rules.decide) and inserts are split per month range,
    # so any failure is treated as infrastructure trouble: retried with backoff, then the
    # processor exits and Kafka redelivers.
    retryable = (Exception,)
    fatal: tuple[type[BaseException], ...] = ()

    def __init__(self, settings: Settings) -> None:
        self._settings = settings
        self._client: Client | None = None

    def _get(self) -> Client:
        if self._client is None:
            s = self._settings
            self._client = clickhouse_connect.get_client(
                host=s.clickhouse_host,
                port=s.clickhouse_http_port,
                username=s.clickhouse_user,
                password=s.clickhouse_password,
                database=s.clickhouse_db,
                connect_timeout=5,
                send_receive_timeout=30,
            )
        return self._client

    def reset(self) -> None:
        if self._client is not None:
            try:
                self._client.close()
            except Exception:
                pass
        self._client = None

    close = reset

    def insert(self, result: BatchResult) -> None:
        client = self._get()
        sensor_rows = [_sensor_row(event, result.ingested_at) for event in result.history]
        for chunk in _month_chunks(sensor_rows, SENSOR_COLUMNS.index("event_time")):
            client.insert("sensor_events", chunk, column_names=SENSOR_COLUMNS)

        anomaly_rows = [
            [
                a.event_time,
                a.detected_at,
                a.parking_id,
                a.sensor_id,
                a.event_id,
                a.anomaly_type,
                a.severity,
                a.details,
            ]
            for a in result.anomalies
        ]
        for chunk in _month_chunks(anomaly_rows, ANOMALY_COLUMNS.index("event_time")):
            client.insert("anomaly_events", chunk, column_names=ANOMALY_COLUMNS)


# Both tables are partitioned by month and ClickHouse refuses an insert block that touches more
# than max_partitions_per_insert_block (100 by default). A replay of old events could span more.
MAX_MONTHS_PER_INSERT = 50


def _month_chunks(rows: list[list], time_index: int) -> Iterator[list[list]]:
    chunk: list[list] = []
    months: set[tuple[int, int]] = set()
    for row in sorted(rows, key=lambda r: r[time_index]):
        month = (row[time_index].year, row[time_index].month)
        if month not in months and len(months) == MAX_MONTHS_PER_INSERT:
            yield chunk
            chunk, months = [], set()
        months.add(month)
        chunk.append(row)
    if chunk:
        yield chunk


def _sensor_row(event, ingested_at: datetime) -> list:
    return [
        event.schema_version,
        event.event_id,
        event.event_time,
        event.parking_id,
        event.sensor_id,
        event.event_type.value,
        event.vehicle_delta,
        event.reported_occupancy,
        event.sensor_status.value if event.sensor_status is not None else None,
        ingested_at,
    ]
