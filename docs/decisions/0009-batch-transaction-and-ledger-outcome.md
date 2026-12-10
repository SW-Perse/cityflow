# ADR-0009: Batch transaction order and the dedup ledger outcome

Status: Accepted (2026-12-10)

## Context

Plan D3 says "insert into `processed_events ... ON CONFLICT DO NOTHING`, then a guarded UPDATE", and D4 says PostgreSQL first, ClickHouse second, Kafka offsets last. D4 was amended to work on batches. Implementing it exposed three details the plan did not settle:

1. An event's decision (applied, anomaly, quarantine) depends on the parking state left by the previous event in the batch, so decisions are sequential, while the ledger insert can only be a bulk write.
2. After a crash between PostgreSQL and ClickHouse, Kafka redelivers the batch. The processor must re-send accepted events to ClickHouse but never quarantined ones (D4: impossible counts must not reach history), so it needs to know what it decided the first time.
3. The sudden-drop rule (plan section 6.3) needs the net entry/exit deltas since the last occupancy reading.

## Decision

One transaction per batch, in this order:

1. Lock the live-status rows of the parkings in the batch (`SELECT ... FOR UPDATE`, sorted).
2. Look up the batch's event ids in `processed_events`, **after** taking the locks.
3. Decide each event in Kafka order against the in-memory locked state (pure functions in `processor/rules.py`).
4. Insert the new ledger rows in one statement (`ON CONFLICT DO NOTHING RETURNING`); if fewer rows come back than expected, abort and retry.
5. Write DLQ rows, alerts, sensor liveness, and guarded state updates (`... AND computed BETWEEN 0 AND capacity`, plus the table CHECK).
6. Commit.

Schema additions: `processed_events.outcome` (`APPLIED`, `ANOMALY`, `QUARANTINE`) and `reason`; `parking_live_status.delta_since_reported`.

## Why this still satisfies D3

Taking the row locks before the ledger lookup serialises any two processors working on the same parking: the second one waits, then sees the first one's committed ledger rows and treats those events as duplicates. The ledger insert is therefore exact, as D3 requires. The `RETURNING` count check is a second line of defence, and the CHECK constraint a third.

## Consequences

- Redelivered batches are harmless: nothing is counted twice, DLQ rows are idempotent per Kafka topic/partition/offset, and ClickHouse is healed from the ledger outcome.
- Quarantined events are ledger entries, so a producer that resends an impossible counter is ignored instead of re-alerted.
- The init scripts changed, so existing local volumes must be recreated once (`docker compose --profile core down -v`). The processor checks the schema at startup and says so.
- One batch is the unit of redelivery. A poison event is isolated by replaying the batch one event per transaction.

## Related

- Plan §4.3 D3, D4 and §6; ADR-0005
- `processor/store.py`, `processor/rules.py`
- `infra/postgres/init/01_schema.sql`
