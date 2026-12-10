import os
import sys

import clickhouse_connect
import psycopg
from confluent_kafka.admin import AdminClient
from dotenv import load_dotenv

load_dotenv(".env.example", override=False)
load_dotenv(".env", override=True)


def required(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing required environment variable: {name}")
    return value


def check_kafka() -> str:
    port = required("KAFKA_HOST_PORT")
    admin = AdminClient({"bootstrap.servers": f"localhost:{port}"})
    metadata = admin.list_topics(timeout=10)
    required_topics = {"parking-events", "parking-events.dlq", "simulator-control"}
    missing = sorted(required_topics.difference(metadata.topics))
    if missing:
        raise RuntimeError("missing topics: " + ", ".join(missing))

    parking_topic = metadata.topics["parking-events"]
    if parking_topic.error is not None:
        raise RuntimeError(str(parking_topic.error))
    if parking_topic.partitions and len(parking_topic.partitions) != 3:
        raise RuntimeError(
            f"parking-events has {len(parking_topic.partitions)} partitions, expected 3"
        )
    return "3 required topics; parking-events has 3 partitions"


def check_postgres() -> str:
    with psycopg.connect(
        host="localhost",
        port=int(required("POSTGRES_PORT")),
        dbname=required("POSTGRES_DB"),
        user=required("POSTGRES_USER"),
        password=required("POSTGRES_PASSWORD"),
        connect_timeout=10,
    ) as connection:
        with connection.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM parkings")
            parking_count = cursor.fetchone()[0]
            cursor.execute("SELECT count(*) FROM sensors")
            sensor_count = cursor.fetchone()[0]

    if parking_count != 3:
        raise RuntimeError(f"parkings count is {parking_count}, expected 3")
    if sensor_count != 6:
        raise RuntimeError(f"sensors count is {sensor_count}, expected 6")
    return f"parkings={parking_count}, sensors={sensor_count}"


def check_clickhouse() -> str:
    client = clickhouse_connect.get_client(
        host="localhost",
        port=int(required("CLICKHOUSE_HTTP_PORT")),
        username=required("CLICKHOUSE_USER"),
        password=required("CLICKHOUSE_PASSWORD"),
        database=required("CLICKHOUSE_DB"),
        connect_timeout=10,
    )
    rows = client.query(
        "SELECT name FROM system.tables WHERE database = {db:String}",
        parameters={"db": required("CLICKHOUSE_DB")},
    ).result_rows
    tables = {row[0] for row in rows}
    required_tables = {
        "sensor_events",
        "occupancy_5min",
        "occupancy_hourly",
        "occupancy_daily",
        "anomaly_events",
    }
    missing = sorted(required_tables.difference(tables))
    if missing:
        raise RuntimeError("missing tables: " + ", ".join(missing))
    return f"{len(required_tables)} required tables present"


def main() -> int:
    checks = {
        "Kafka": check_kafka,
        "PostgreSQL": check_postgres,
        "ClickHouse": check_clickhouse,
    }

    print("+-------------+--------+------------------------------------------------------+")
    print("| Component   | Status | Detail                                               |")
    print("+-------------+--------+------------------------------------------------------+")

    failed = False
    for name, check in checks.items():
        try:
            detail = check()
            status = "PASS"
        except Exception as error:
            detail = str(error)
            status = "FAIL"
            failed = True
        detail = detail[:52]
        print(f"| {name:<11} | {status:<6} | {detail:<52} |")

    print("+-------------+--------+------------------------------------------------------+")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
