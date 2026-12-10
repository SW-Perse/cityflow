"""PostgreSQL stage: the exact batch transaction (plan D3 and D4).

One call to PostgresStore.apply_batch is one PostgreSQL transaction:

  1. ensure a live-status row exists for each parking in the batch
  2. lock those rows (SELECT ... FOR UPDATE) in a fixed order
  3. look up already-processed event ids (the dedup ledger) *after* taking the locks,
     so a concurrent processor can never apply the same event twice
  4. decide each event in Kafka order against the in-memory locked state (rules.decide)
  5. write: ledger rows, DLQ rows, alerts, sensor liveness, guarded state UPDATEs
  6. COMMIT

Nothing outside this transaction is written. If any step raises, PostgreSQL rolls back, the
Kafka offsets are not committed, and the batch is redelivered.
"""

import json
from datetime import datetime

import psycopg
from psycopg.types.json import Jsonb

from contracts.dlq import REASON_META, DLQReason
from contracts.events import EventType

from .classify import clean_text
from .models import (
    Accepted,
    AnomalyRow,
    BatchResult,
    DlqRecord,
    EventOutcome,
    Item,
    ReferenceData,
    Rejected,
)
from .rules import (
    AWAITING_FIRST_EVENT,
    QUALITY_ALERT_TYPES,
    LedgerOutcome,
    ParkingState,
    Thresholds,
    decide,
    ledger_to_history,
)

REQUIRED_COLUMNS = {
    ("processed_events", "outcome"),
    ("processed_events", "reason"),
    ("parking_live_status", "delta_since_reported"),
}


class SchemaOutOfDate(Exception):
    """The database was initialised from an older DDL; it must be recreated."""


class LedgerConflict(Exception):
    """An event id was inserted by someone else mid-transaction; retrying resolves it."""


class StateGuardViolation(Exception):
    """The guarded UPDATE refused a value outside 0..capacity (defence in depth)."""


class PostgresStore:
    # Connection problems and ledger races are retried with backoff by the pipeline.
    retryable = (psycopg.OperationalError, psycopg.InterfaceError, LedgerConflict)
    # Wrong SQL or an outdated schema is systemic: fail loudly instead of filling the DLQ.
    fatal = (psycopg.ProgrammingError, SchemaOutOfDate)

    def __init__(self, dsn: str, thresholds: Thresholds) -> None:
        self._dsn = dsn
        self._thresholds = thresholds
        self._conn: psycopg.Connection | None = None

    # ----- connection -----------------------------------------------------------------

    def _connection(self) -> psycopg.Connection:
        if self._conn is None or self._conn.closed:
            self._conn = psycopg.connect(self._dsn, autocommit=True)
        return self._conn

    def reset(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
            except psycopg.Error:
                pass
        self._conn = None

    close = reset

    # ----- startup checks and reference ------------------------------------------------

    def verify_schema(self) -> None:
        with self._connection().cursor() as cur:
            cur.execute(
                "SELECT table_name, column_name FROM information_schema.columns "
                "WHERE table_schema = 'public'"
            )
            present = set(cur.fetchall())
        missing = REQUIRED_COLUMNS - present
        if missing:
            names = ", ".join(f"{t}.{c}" for t, c in sorted(missing))
            raise SchemaOutOfDate(
                f"PostgreSQL schema is out of date (missing {names}). The init scripts only run on "
                "an empty volume: recreate it with `docker compose --profile core down -v`."
            )

    def load_reference(self) -> ReferenceData:
        with self._connection().cursor() as cur:
            cur.execute("SELECT parking_id FROM parkings")
            parkings = frozenset(row[0] for row in cur.fetchall())
            cur.execute("SELECT sensor_id, parking_id, active FROM sensors")
            sensors = {row[0]: (row[1], row[2]) for row in cur.fetchall()}
        return ReferenceData(parkings, sensors)

    # ----- the batch transaction -------------------------------------------------------

    def apply_batch(self, items: list[Item], ingested_at: datetime) -> BatchResult:
        result = BatchResult(ingested_at)
        events = [item.event for item in items if isinstance(item, Accepted)]
        conn = self._connection()
        with conn.transaction(), conn.cursor() as cur:
            states = self._lock_states(cur, sorted({e.parking_id for e in events}))
            known = self._lookup_ledger(cur, [e.event_id for e in events])
            writes = self._decide_all(items, states, known, ingested_at, result)
            self._write(cur, writes, result, ingested_at)
        return result

    def _lock_states(self, cur: psycopg.Cursor, parking_ids: list[str]) -> dict[str, ParkingState]:
        if not parking_ids:
            return {}
        cur.execute(
            "INSERT INTO parking_live_status "
            "(parking_id, computed_occupancy, status, status_reason) "
            "SELECT parking_id, 0, 'INCERTAIN', %s FROM parkings WHERE parking_id = ANY(%s) "
            "ON CONFLICT (parking_id) DO NOTHING",
            (AWAITING_FIRST_EVENT, parking_ids),
        )
        cur.execute(
            "SELECT s.parking_id, p.capacity, p.alert_threshold_pct, s.computed_occupancy, "
            "       s.reported_occupancy, s.reported_at, s.delta_since_reported, "
            "       s.status, s.status_reason "
            "FROM parking_live_status s JOIN parkings p ON p.parking_id = s.parking_id "
            "WHERE s.parking_id = ANY(%s) ORDER BY s.parking_id FOR UPDATE OF s",
            (parking_ids,),
        )
        return {row[0]: ParkingState(*row) for row in cur.fetchall()}

    def _lookup_ledger(
        self, cur: psycopg.Cursor, event_ids: list[str]
    ) -> dict[str, tuple[str, str | None]]:
        if not event_ids:
            return {}
        cur.execute(
            "SELECT event_id, outcome, reason FROM processed_events WHERE event_id = ANY(%s)",
            (event_ids,),
        )
        return {row[0]: (row[1], row[2]) for row in cur.fetchall()}

    def _decide_all(
        self,
        items: list[Item],
        states: dict[str, ParkingState],
        known: dict[str, tuple[str, str | None]],
        ingested_at: datetime,
        result: BatchResult,
    ) -> "_Writes":
        writes = _Writes(states)
        for item in items:
            inbound = item.inbound
            if isinstance(item, Rejected):
                _record_dlq(result, item.inbound, item.reason.value, item.detail, item.parking_id)
                continue

            event = item.event
            state = writes.working.get(event.parking_id)
            if state is None:  # parking removed from the referential after the cache was loaded
                _record_dlq(
                    result,
                    inbound,
                    DLQReason.UNKNOWN_PARKING.value,
                    f"unknown parking {event.parking_id!r}",
                    None,
                )
                continue

            writes.sensors_seen.add(event.sensor_id)
            writes.latest_event_time[event.parking_id] = max(
                writes.latest_event_time.get(event.parking_id, event.event_time), event.event_time
            )

            previous = known.get(event.event_id)
            if previous is not None:
                _record_duplicate(result, writes, item, previous, ingested_at)
                continue

            decision = decide(event, state, ingested_at, self._thresholds)
            writes.working[event.parking_id] = decision.state
            known[event.event_id] = (decision.outcome.value, decision.reason)
            writes.ledger.append((event.event_id, decision.outcome.value, decision.reason))

            if decision.history:
                _queue_history(result, writes, event)
            if decision.outcome is not LedgerOutcome.APPLIED:
                assert decision.reason is not None
                _record_dlq(
                    result, inbound, decision.reason, decision.detail, event.parking_id, event
                )
                if decision.reason in QUALITY_ALERT_TYPES:
                    _queue_anomaly(
                        result,
                        writes,
                        event,
                        decision.reason,
                        {"detail": decision.detail, "outcome": decision.outcome.value},
                        ingested_at,
                    )
            else:
                result.outcomes.append(
                    EventOutcome(
                        inbound.partition,
                        inbound.offset,
                        event.event_id,
                        event.parking_id,
                        LedgerOutcome.APPLIED.value,
                        None,
                    )
                )
                result.stats["outcome.APPLIED"] += 1
            if decision.alert is not None:
                writes.alerts.append(("open", event.parking_id, decision.alert, None))
            if decision.close_alert_types:
                writes.alerts.append(
                    ("close", event.parking_id, None, list(decision.close_alert_types))
                )
            if event.event_type is EventType.SENSOR_STATUS and decision.history:
                assert event.sensor_status is not None
                current = writes.sensor_status.get(event.sensor_id)
                if current is None or event.event_time >= current[1]:
                    writes.sensor_status[event.sensor_id] = (
                        event.sensor_status.value,
                        event.event_time,
                    )
        return writes

    def _write(
        self, cur: psycopg.Cursor, writes: "_Writes", result: BatchResult, ingested_at: datetime
    ) -> None:
        if writes.ledger:
            cur.execute(
                "INSERT INTO processed_events (event_id, outcome, reason, processed_at) "
                "SELECT * FROM unnest(%s::text[], %s::text[], %s::text[], %s::timestamptz[]) "
                "ON CONFLICT (event_id) DO NOTHING RETURNING event_id",
                (
                    [row[0] for row in writes.ledger],
                    [row[1] for row in writes.ledger],
                    [row[2] for row in writes.ledger],
                    [ingested_at] * len(writes.ledger),
                ),
            )
            if len(cur.fetchall()) != len(writes.ledger):
                raise LedgerConflict("processed_events changed while the batch was being decided")

        if result.dlq:
            # Idempotent per Kafka coordinates: a redelivered batch never duplicates a DLQ row.
            cur.executemany(
                "INSERT INTO dlq_events (raw_payload, reason, outcome, detail, topic, partition, "
                "                        kafka_offset, received_at, processor_version) "
                "SELECT %(raw)s::bytea, %(reason)s::text, %(outcome)s::text, %(detail)s::text, "
                "       %(topic)s::text, %(partition)s::int, %(offset)s::bigint, "
                "       %(at)s::timestamptz, %(version)s::text "
                "WHERE NOT EXISTS (SELECT 1 FROM dlq_events WHERE topic = %(topic)s::text "
                "                  AND partition = %(partition)s::int "
                "                  AND kafka_offset = %(offset)s::bigint)",
                [
                    {
                        "raw": record.inbound.value,
                        "reason": record.reason,
                        "outcome": record.outcome,
                        "detail": clean_text(record.detail),
                        "topic": record.inbound.topic,
                        "partition": record.inbound.partition,
                        "offset": record.inbound.offset,
                        "at": ingested_at,
                        "version": PROCESSOR_VERSION,
                    }
                    for record in result.dlq
                ],
            )

        for action, parking_id, alert, close_types in writes.alerts:
            if action == "open":
                assert alert is not None
                cur.execute(
                    "INSERT INTO alerts (type, severity, parking_id, opened_at, details) "
                    "VALUES (%s, %s, %s, %s, %s) "
                    "ON CONFLICT (parking_id, type) WHERE closed_at IS NULL DO NOTHING",
                    (alert.type, alert.severity, parking_id, ingested_at, Jsonb(alert.details)),
                )
            else:
                cur.execute(
                    "UPDATE alerts SET closed_at = GREATEST(%s::timestamptz, opened_at) "
                    "WHERE parking_id = %s AND type = ANY(%s) AND closed_at IS NULL",
                    (ingested_at, parking_id, close_types),
                )

        for sensor_id in sorted(writes.sensors_seen):
            status, status_at = writes.sensor_status.get(sensor_id, (None, None))
            cur.execute(
                "UPDATE sensors SET "
                "  last_seen_at = GREATEST(COALESCE(last_seen_at, %(seen)s::timestamptz), "
                "                          %(seen)s::timestamptz), "
                "  last_status = CASE WHEN %(status)s::text IS NOT NULL AND "
                "      (last_status_at IS NULL OR %(status_at)s::timestamptz >= last_status_at) "
                "      THEN %(status)s::text ELSE last_status END, "
                "  last_status_at = CASE WHEN %(status)s::text IS NOT NULL AND "
                "      (last_status_at IS NULL OR %(status_at)s::timestamptz >= last_status_at) "
                "      THEN %(status_at)s::timestamptz ELSE last_status_at END "
                "WHERE sensor_id = %(sensor_id)s",
                {
                    "seen": ingested_at,
                    "status": status,
                    "status_at": status_at,
                    "sensor_id": sensor_id,
                },
            )

        for parking_id in sorted(writes.latest_event_time):
            state = writes.working[parking_id]
            cur.execute(
                "UPDATE parking_live_status s SET "
                "  computed_occupancy = %(computed)s::int, "
                "  reported_occupancy = %(reported)s::int, "
                "  reported_at = %(reported_at)s::timestamptz, "
                "  delta_since_reported = %(delta)s::int, "
                "  status = %(status)s::text, status_reason = %(reason)s::text, "
                "  last_event_at = GREATEST(COALESCE(s.last_event_at, %(now)s::timestamptz), "
                "                           %(now)s::timestamptz), "
                "  last_event_time = GREATEST("
                "      COALESCE(s.last_event_time, %(event_time)s::timestamptz), "
                "                             %(event_time)s::timestamptz), "
                "  updated_at = %(now)s::timestamptz "
                "FROM parkings p "
                "WHERE p.parking_id = s.parking_id AND s.parking_id = %(parking_id)s::text "
                "  AND %(computed)s::int BETWEEN 0 AND p.capacity",
                {
                    "computed": state.computed_occupancy,
                    "reported": state.reported_occupancy,
                    "reported_at": state.reported_at,
                    "delta": state.delta_since_reported,
                    "status": state.status,
                    "reason": state.status_reason,
                    "now": ingested_at,
                    "event_time": writes.latest_event_time[parking_id],
                    "parking_id": parking_id,
                },
            )
            if cur.rowcount != 1:
                raise StateGuardViolation(
                    f"state update for {parking_id} refused: computed occupancy "
                    f"{state.computed_occupancy} is outside 0..capacity"
                )


PROCESSOR_VERSION = "cityflow-processor/0.1"


class _Writes:
    """What one batch has decided so far, applied to PostgreSQL in a fixed order at the end."""

    def __init__(self, states: dict[str, ParkingState]) -> None:
        self.working: dict[str, ParkingState] = dict(states)
        self.latest_event_time: dict[str, datetime] = {}
        self.sensors_seen: set[str] = set()
        self.sensor_status: dict[str, tuple[str, datetime]] = {}
        self.ledger: list[tuple[str, str, str | None]] = []
        self.alerts: list[tuple[str, str, object, list[str] | None]] = []
        self.queued_history: set[str] = set()
        self.queued_anomalies: set[str] = set()


def _record_dlq(
    result: BatchResult,
    inbound,
    reason: str,
    detail: str,
    parking_id: str | None,
    event=None,
) -> None:
    outcome = REASON_META[DLQReason(reason)].outcome.value
    result.dlq.append(DlqRecord(inbound, reason, outcome, detail, parking_id))
    result.outcomes.append(
        EventOutcome(
            inbound.partition,
            inbound.offset,
            event.event_id if event is not None else None,
            parking_id,
            outcome,
            reason,
        )
    )
    result.stats[f"outcome.{outcome}"] += 1
    result.stats[f"reason.{reason}"] += 1


def _queue_history(result: BatchResult, writes: _Writes, event) -> None:
    if event.event_id not in writes.queued_history:
        writes.queued_history.add(event.event_id)
        result.history.append(event)


def _queue_anomaly(
    result: BatchResult,
    writes: _Writes,
    event,
    reason: str,
    details: dict[str, str],
    ingested_at: datetime,
) -> None:
    if event.event_id in writes.queued_anomalies:
        return
    writes.queued_anomalies.add(event.event_id)
    severity = "CRITICAL" if reason == DLQReason.IMPOSSIBLE_COUNT.value else "WARNING"
    result.anomalies.append(
        AnomalyRow(
            event_time=event.event_time,
            detected_at=ingested_at,
            parking_id=event.parking_id,
            sensor_id=event.sensor_id,
            event_id=event.event_id,
            anomaly_type=reason,
            severity=severity,
            details=json.dumps(details, separators=(",", ":")),
        )
    )


def _record_duplicate(
    result: BatchResult,
    writes: _Writes,
    item: Accepted,
    previous: tuple[str, str | None],
    ingested_at: datetime,
) -> None:
    """A repeated event id changes no state, but heals a crash between PostgreSQL and ClickHouse."""
    event = item.event
    outcome, reason = previous
    result.outcomes.append(
        EventOutcome(
            item.inbound.partition,
            item.inbound.offset,
            event.event_id,
            event.parking_id,
            "IGNORE",
            DLQReason.DUPLICATE_EVENT.value,
        )
    )
    result.stats["outcome.IGNORE"] += 1
    result.stats[f"reason.{DLQReason.DUPLICATE_EVENT.value}"] += 1
    if ledger_to_history(outcome, reason):
        _queue_history(result, writes, event)
    if reason in QUALITY_ALERT_TYPES:
        # Includes quarantined impossible counts: their anomaly row must survive a crash too.
        _queue_anomaly(
            result,
            writes,
            event,
            reason,
            {"detail": "re-sent after redelivery; see dlq_events", "outcome": outcome},
            ingested_at,
        )
