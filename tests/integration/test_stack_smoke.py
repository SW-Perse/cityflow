"""Verify that the Compose stack initialized Kafka topics and database tables."""

import os
from pathlib import Path

import clickhouse_connect
import psycopg
import pytest
from confluent_kafka.admin import AdminClient
from dotenv import dotenv_values

pytestmark = pytest.mark.integration

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
EXAMPLE_ENV = dotenv_values(REPOSITORY_ROOT / ".env.example")
LOCAL_ENV = dotenv_values(REPOSITORY_ROOT / ".env")

EXPECTED_TOPICS = {
    "parking-events",
    "parking-events.dlq",
    "simulator-control",
}
EXPECTED_POSTGRES_TABLES = {
    "parkings",
    "sensors",
    "parking_live_status",
    "processed_events",
    "alerts",
    "dlq_events",
    "context_signals",
    "pipeline_runs",
}
EXPECTED_CLICKHOUSE_TABLES = {
    "sensor_events",
    "occupancy_5min",
    "occupancy_hourly",
    "occupancy_daily",
    "anomaly_events",
}


def setting(name: str) -> str:
    """Resolve a stack setting from the environment, local env, then example env."""
    value = os.environ.get(name) or LOCAL_ENV.get(name) or EXAMPLE_ENV.get(name)
    if value is None:
        raise RuntimeError(f"Missing integration-test setting: {name}")
    return value


def test_stack_topics_and_tables_exist() -> None:
    kafka = AdminClient({"bootstrap.servers": f"localhost:{setting('KAFKA_HOST_PORT')}"})
    topics = set(kafka.list_topics(timeout=10).topics)
    assert EXPECTED_TOPICS <= topics

    with psycopg.connect(
        host="localhost",
        port=int(setting("POSTGRES_PORT")),
        dbname=setting("POSTGRES_DB"),
        user=setting("POSTGRES_USER"),
        password=setting("POSTGRES_PASSWORD"),
        connect_timeout=5,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT table_name FROM information_schema.tables WHERE table_schema = 'public'"
            )
            postgres_tables = {row[0] for row in cursor.fetchall()}
    assert EXPECTED_POSTGRES_TABLES <= postgres_tables

    clickhouse = clickhouse_connect.get_client(
        host="localhost",
        port=int(setting("CLICKHOUSE_HTTP_PORT")),
        username=setting("CLICKHOUSE_USER"),
        password=setting("CLICKHOUSE_PASSWORD"),
        database=setting("CLICKHOUSE_DB"),
    )
    try:
        clickhouse_tables = {row[0] for row in clickhouse.query("SHOW TABLES").result_rows}
    finally:
        clickhouse.close()
    assert EXPECTED_CLICKHOUSE_TABLES <= clickhouse_tables
