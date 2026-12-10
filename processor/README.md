# Processor

The single place where parking events are validated and applied (plan D1). Run it with `make processor` or `uv run python -m processor` after `make up`.

## The batch loop

New to this? Read the [plain-language diagrams](../docs/processor-batch-flow.md) first.

```text
consume up to 500 messages or 1 s  (manual offsets, group cityflow-processor)
  1. parse + contract check              -> DLQ (REJECT)          classify.py
  2. reference + timestamp check         -> DLQ (REJECT)          classify.py
  3. ONE PostgreSQL transaction          store.py + rules.py
       lock the parkings' live-status rows (FOR UPDATE)
       look up already-processed event ids (dedup ledger)
       decide each event in Kafka order (pure rules)
       write ledger, DLQ rows, alerts, sensor liveness, guarded state UPDATEs
  4. ONE ClickHouse batch insert (events + anomalies)               history.py
  5. copy rejected/quarantined payloads to parking-events.dlq       worker.py
  6. commit the Kafka offsets, last                                 worker.py
```

If any step raises, the offsets are not committed and Kafka redelivers the batch. That is safe: PostgreSQL deduplicates on `event_id`, and a duplicate is still re-sent to ClickHouse (except quarantined events), so a crash between the two stores heals itself.

## What happens to each message

| Outcome | Examples | PostgreSQL | ClickHouse | Kafka DLQ topic |
|---|---|---|---|---|
| Applied | normal ENTRY / EXIT / SNAPSHOT / SENSOR_STATUS | ledger, live state | `sensor_events` | no |
| IGNORE | duplicate `event_id` | nothing (metric + log) | re-sent for healing | no |
| REJECT | malformed JSON, bad schema, unknown parking/sensor, future timestamp | `dlq_events` | no | yes |
| QUARANTINE | impossible count (outside 0..capacity), stale event | `dlq_events`, ledger; impossible count also alert + `INCERTAIN` | stale only | yes |
| ANOMALY | sudden drop, snapshot mismatch/contradiction | `dlq_events`, ledger, alert, `INCERTAIN` | `sensor_events` + `anomaly_events` | no |

An unexpected exception on one event never stops the batch: the batch is replayed one event per transaction and the failing event goes to the DLQ as `PROCESSING_ERROR` with its stack trace. Connection errors are retried with backoff (then the processor exits and Kafka redelivers). A wrong schema or SQL error exits immediately instead of filling the DLQ.

## Files

| File | Role |
|---|---|
| `rules.py` | Pure state rules (plan section 6): bounds, snapshot reconciliation, sudden drop, `INCERTAIN` recovery |
| `classify.py` | Stages 1-2, never raises |
| `store.py` | The PostgreSQL batch transaction |
| `history.py` | ClickHouse batch insert |
| `pipeline.py` | Orchestration, retry, poison-event isolation, logging |
| `worker.py` | Kafka consume loop, manual commit, DLQ topic copy |
| `config.py` | Settings (`.env` for infrastructure, `PROCESSOR_*` for tuning) |

## Settings

Infrastructure comes from `.env` (see `.env.example`). Tuning, all optional: `PROCESSOR_BATCH_SIZE`, `PROCESSOR_BATCH_TIMEOUT_S`, `PROCESSOR_LOG_LEVEL` (`DEBUG` logs every event), `PROCESSOR_STALE_AFTER_S`, `PROCESSOR_FUTURE_SKEW_S`, `PROCESSOR_DRIFT_MIN_VEHICLES`, `PROCESSOR_DRIFT_PCT`, `PROCESSOR_DROP_PCT`, `PROCESSOR_DROP_WINDOW_S`, `PROCESSOR_CONTRADICTION_WINDOW_S`. See `config.py`.

## Not in the processor yet

The silence watchdog and the durable-saturation alert (plan D7, J5), and the processed-events purge (plan section 4.5).
