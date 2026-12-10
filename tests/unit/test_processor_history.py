"""Guard against drift between the ClickHouse DDL and the columns the processor inserts."""

import re
from datetime import UTC, datetime
from pathlib import Path

from processor_testkit import entry, snapshot

from processor.history import ANOMALY_COLUMNS, SENSOR_COLUMNS, ClickHouseHistory, _sensor_row
from processor.models import AnomalyRow, BatchResult

DDL = (
    Path(__file__).resolve().parents[2] / "infra/clickhouse/init/01_cityflow_tables.sql"
).read_text(encoding="utf-8")


def ddl_columns(table: str) -> list[str]:
    body = re.search(
        rf"CREATE TABLE IF NOT EXISTS cityflow\.{table}\s*\((.*?)\)\s*ENGINE", DDL, re.S
    )
    assert body, table
    lines = [line.strip() for line in body.group(1).splitlines()]
    return [line.split()[0] for line in lines if line and not line.startswith("--")]


def test_insert_columns_match_the_clickhouse_tables_in_order() -> None:
    assert SENSOR_COLUMNS == ddl_columns("sensor_events")
    assert ANOMALY_COLUMNS == ddl_columns("anomaly_events")


class FakeClient:
    def __init__(self) -> None:
        self.inserts: list[tuple[str, list, list[str]]] = []

    def insert(self, table, rows, column_names) -> None:
        self.inserts.append((table, rows, column_names))


def test_one_batch_is_one_insert_per_table_with_enum_values_as_strings() -> None:
    at = datetime(2026, 12, 10, 12, tzinfo=UTC)
    result = BatchResult(at)
    result.history = [entry(1, seq=i, at=at) for i in range(300)] + [snapshot(None, seq=999, at=at)]
    result.anomalies = [
        AnomalyRow(at, at, "PERRACHE_01", "GATE_A_01", "GATE_A_01:1", "X", "WARNING", "{}")
    ]

    history = ClickHouseHistory.__new__(ClickHouseHistory)
    client = FakeClient()
    history._get = lambda: client  # type: ignore[method-assign]
    history.insert(result)

    assert [t for t, _, _ in client.inserts] == ["sensor_events", "anomaly_events"]
    rows = client.inserts[0][1]
    assert len(rows) == 301  # 301 events, a single insert
    assert rows[0][5] == "ENTRY" and rows[0][8] is None
    assert rows[-1][6:8] == [None, None]  # vehicle_delta and reported_occupancy stay NULL


def test_sensor_row_layout() -> None:
    at = datetime(2026, 12, 10, 12, tzinfo=UTC)
    row = _sensor_row(entry(2, seq=5, at=at), at)
    assert dict(zip(SENSOR_COLUMNS, row, strict=True))["event_id"] == "GATE_A_01:5"


def test_a_replay_spanning_many_months_is_split_below_the_partition_limit() -> None:
    # ClickHouse refuses an insert touching more than 100 monthly partitions (reviewer finding).
    result = BatchResult(datetime(2026, 12, 10, tzinfo=UTC))
    result.history = [
        entry(1, seq=i, at=datetime(2006 + i // 12, 1 + i % 12, 1, tzinfo=UTC)) for i in range(240)
    ]
    history = ClickHouseHistory.__new__(ClickHouseHistory)
    client = FakeClient()
    history._get = lambda: client  # type: ignore[method-assign]
    history.insert(result)

    time_index = SENSOR_COLUMNS.index("event_time")
    sizes = [len(rows) for _, rows, _ in client.inserts]
    assert sum(sizes) == 240
    for _, rows, _ in client.inserts:
        assert len({(r[time_index].year, r[time_index].month) for r in rows}) <= 50
    assert len(sizes) == 5  # 240 months / 50 per insert
