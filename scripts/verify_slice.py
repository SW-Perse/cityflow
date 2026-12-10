"""Check the live vertical slice: inject the plan's scenarios into Kafka, verify both databases.

Needs the stack (`make up`) and the processor (`make processor`) running, and the simulator
stopped, because the checks compare exact counts. It writes real events to the dev databases.
"""

import os
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path

import clickhouse_connect
import psycopg
from confluent_kafka import Producer
from dotenv import load_dotenv

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from contracts.events import EventType, ParkingEvent
from contracts.parsing import build_event_id
from simulator.faults import FaultType, craft_fault_payloads

load_dotenv(".env.example", override=False)
load_dotenv(".env", override=True)

PARKING = "PERRACHE_01"
SENSOR = "GATE_A_01"
WAIT_S = 20


def env(name: str) -> str:
    value = os.getenv(name)
    if not value:
        raise RuntimeError(f"Missing environment variable: {name}")
    return value


def wait_for(condition: Callable[[], bool], seconds: float = WAIT_S) -> bool:
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if condition():
            return True
        time.sleep(0.5)
    return condition()


class Slice:
    def __init__(self) -> None:
        self.pg = psycopg.connect(
            host="localhost",
            port=int(env("POSTGRES_PORT")),
            dbname=env("POSTGRES_DB"),
            user=env("POSTGRES_USER"),
            password=env("POSTGRES_PASSWORD"),
            autocommit=True,
        )
        self.ch = clickhouse_connect.get_client(
            host="localhost",
            port=int(env("CLICKHOUSE_HTTP_PORT")),
            username=env("CLICKHOUSE_USER"),
            password=env("CLICKHOUSE_PASSWORD"),
            database=env("CLICKHOUSE_DB"),
        )
        bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", f"localhost:{env('KAFKA_HOST_PORT')}")
        self.producer = Producer({"bootstrap.servers": bootstrap})
        self.capacity = self.one("SELECT capacity FROM parkings WHERE parking_id = %s", PARKING)
        self.sequence = (1 << 128) + time.time_ns()  # same reserved range as inject_fault.py

    def one(self, sql: str, *params: object):
        return self.pg.execute(sql, params).fetchone()[0]

    def live(self) -> tuple:
        return self.pg.execute(
            "SELECT computed_occupancy, status, status_reason FROM parking_live_status "
            "WHERE parking_id = %s",
            (PARKING,),
        ).fetchone()

    def starting_point(self) -> tuple[datetime, int]:
        """A time after the last reading and an occupancy consistent with the current state, so
        the script is repeatable and does not depend on what ran before."""
        computed, reported, reported_at = self.pg.execute(
            "SELECT computed_occupancy, reported_occupancy, reported_at FROM parking_live_status "
            "WHERE parking_id = %s",
            (PARKING,),
        ).fetchone()
        now = datetime.now(UTC).replace(microsecond=0)
        start = now if reported_at is None else max(now, reported_at + timedelta(seconds=1))
        occupancy = round(self.capacity * 0.25) if reported is None else computed
        return start, max(50, min(occupancy, self.capacity - 50))

    def count(self, table: str, where: str = "TRUE", *params: object) -> int:
        return self.one(f"SELECT count(*) FROM {table} WHERE {where}", *params)

    def template(self, at: datetime, occupancy: int) -> ParkingEvent:
        self.sequence += 10
        return ParkingEvent(
            schema_version=1,
            event_id=build_event_id(SENSOR, self.sequence),
            event_time=at,
            parking_id=PARKING,
            sensor_id=SENSOR,
            event_type=EventType.SNAPSHOT,
            reported_occupancy=occupancy,
        )

    def publish(self, payloads: list[bytes]) -> None:
        for payload in payloads:
            self.producer.produce("parking-events", key=PARKING.encode(), value=payload)
        if self.producer.flush(10):
            raise RuntimeError("Kafka did not accept the injected messages")

    def processed(self) -> int:
        return self.count("processed_events")


def run() -> int:
    s = Slice()
    results: list[tuple[str, bool, str]] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        results.append((name, ok, detail))

    now, baseline = s.starting_point()

    # 0. Establish a known baseline with a valid snapshot consistent with the current state.
    base_event = s.template(now, baseline)
    before = s.processed()
    s.publish([base_event.model_dump_json().encode()])
    check(
        "baseline snapshot applied",
        wait_for(lambda: s.processed() == before + 1 and s.live()[0] == baseline),
        f"live={s.live()}",
    )

    # 1. Duplicates after reconnection: 20 copies of one +1 entry count once (plan section 11).
    duplicate = s.template(now + timedelta(seconds=1), baseline)
    before = s.processed()
    s.publish(craft_fault_payloads(duplicate, FaultType.DUPLICATE, count=20))
    check(
        "20 duplicate entries counted once",
        wait_for(lambda: s.processed() == before + 1 and s.live()[0] == baseline + 1),
        f"live={s.live()}",
    )
    check(
        "duplicate stored once in ClickHouse history",
        wait_for(
            lambda: (
                s.ch.query(
                    "SELECT count() FROM sensor_events FINAL WHERE event_id = {id:String}",
                    parameters={"id": duplicate.event_id},
                ).result_rows[0][0]
                == 1
            )
        ),
    )

    # 2. A malformed message goes to the DLQ and the pipeline keeps running.
    dlq_before = s.count("dlq_events", "reason = 'MALFORMED_JSON'")
    s.publish(craft_fault_payloads(s.template(now, 0), FaultType.MALFORMED))
    check(
        "malformed message stored in the DLQ",
        wait_for(lambda: s.count("dlq_events", "reason = 'MALFORMED_JSON'") == dlq_before + 1),
    )

    # 3. Impossible counter: quarantined, critical alert, INCERTAIN, never in history.
    impossible = s.template(now + timedelta(seconds=2), 0)
    s.publish(craft_fault_payloads(impossible, FaultType.OVER_CAPACITY, capacity=s.capacity))
    check(
        "impossible counter: INCERTAIN + quarantine",
        wait_for(lambda: s.live()[1:] == ("INCERTAIN", "IMPOSSIBLE_COUNT")),
        f"live={s.live()}",
    )
    check(
        "impossible counter: critical alert open",
        wait_for(
            lambda: (
                s.count(
                    "alerts",
                    "type = 'IMPOSSIBLE_COUNT' AND severity = 'CRITICAL' AND closed_at IS NULL",
                )
                >= 1
            )
        ),
    )
    check(
        "impossible counter: anomaly recorded in ClickHouse",
        wait_for(
            lambda: (
                s.ch.query(
                    "SELECT count() FROM anomaly_events WHERE anomaly_type = 'IMPOSSIBLE_COUNT'"
                ).result_rows[0][0]
                >= 1
            )
        ),
    )

    # 4. Snapshot 0 right after a high one: flagged, never shown as an empty parking.
    drop = s.template(now + timedelta(seconds=3), 0)
    s.publish(craft_fault_payloads(drop, FaultType.SUDDEN_DROP, capacity=s.capacity))
    check(
        "sudden drop flagged, computed occupancy not zeroed",
        wait_for(lambda: s.live()[2] == "SUDDEN_DROP" and s.live()[0] == baseline + 1),
        f"live={s.live()}",
    )

    # 5. Healthy data resumes: a consistent snapshot restores OK.
    recovery = s.template(now + timedelta(seconds=70), baseline + 1)
    s.publish([recovery.model_dump_json().encode()])
    check(
        "consistent snapshot restores OK",
        wait_for(lambda: s.live()[1] == "OK"),
        f"live={s.live()}",
    )

    print("+" + "-" * 62 + "+--------+")
    failed = False
    for name, ok, detail in results:
        failed |= not ok
        print(f"| {name:<60} | {'PASS' if ok else 'FAIL':<6} |" + (f"  {detail}" if not ok else ""))
    print("+" + "-" * 62 + "+--------+")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(run())
