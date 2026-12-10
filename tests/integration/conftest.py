"""Fixtures shared by the integration tests that need a throwaway PostgreSQL database.

The server is the compose PostgreSQL, or any superuser connection string given in
PROCESSOR_TEST_ADMIN_DSN. Each test gets its own database built from the project's own DDL.
"""

import csv
import os
import uuid
from pathlib import Path

import psycopg
import pytest
from dotenv import dotenv_values
from psycopg.conninfo import make_conninfo

from processor.rules import Thresholds
from processor.store import PostgresStore

ROOT = Path(__file__).resolve().parents[2]


def admin_dsn() -> str:
    override = os.environ.get("PROCESSOR_TEST_ADMIN_DSN")
    if override:
        return override
    env = {**dotenv_values(ROOT / ".env.example"), **dotenv_values(ROOT / ".env")}
    return make_conninfo(
        host="localhost",
        port=int(env["POSTGRES_PORT"]),
        dbname=env["POSTGRES_DB"],
        user=env["POSTGRES_USER"],
        password=env["POSTGRES_PASSWORD"],
        connect_timeout=5,
    )


def load_reference(conn: psycopg.Connection) -> None:
    """Same data as 02_seed_reference.sql, loaded from the CSVs without a server-side COPY."""
    with (ROOT / "data/reference/parkings.csv").open(encoding="utf-8", newline="") as file:
        for row in csv.DictReader(file):
            conn.execute(
                "INSERT INTO parkings VALUES (%(parking_id)s, %(name)s, %(address)s, "
                "%(latitude)s, %(longitude)s, %(zone)s, %(capacity)s, %(charging_points)s, "
                "%(alert_threshold_pct)s)",
                row,
            )
    with (ROOT / "data/reference/sensors.csv").open(encoding="utf-8", newline="") as file:
        for row in csv.DictReader(file):
            conn.execute(
                "INSERT INTO sensors (sensor_id, parking_id, type, active) "
                "VALUES (%(sensor_id)s, %(parking_id)s, %(type)s, %(active)s)",
                row,
            )
    conn.execute(
        "INSERT INTO parking_live_status (parking_id, computed_occupancy, status, status_reason) "
        "SELECT parking_id, 0, 'INCERTAIN', 'AWAITING_FIRST_EVENT' FROM parkings"
    )


@pytest.fixture
def dsn():
    name = f"cityflow_test_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(admin_dsn(), autocommit=True) as admin:
        admin.execute(f'CREATE DATABASE "{name}"')
    test_dsn = make_conninfo(admin_dsn(), dbname=name)
    try:
        with psycopg.connect(test_dsn, autocommit=True) as conn:
            conn.execute((ROOT / "infra/postgres/init/01_schema.sql").read_text(encoding="utf-8"))
            load_reference(conn)
        yield test_dsn
    finally:
        with psycopg.connect(admin_dsn(), autocommit=True) as admin:
            admin.execute(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)')


@pytest.fixture
def store(dsn):
    instance = PostgresStore(dsn, Thresholds())
    yield instance
    instance.close()
