# Demo: the J4 vertical slice, step by step

What this shows: events flow from a simulator through Kafka, a validating processor, PostgreSQL (live state) and ClickHouse (history). Bad data is caught, not hidden. **There is no dashboard yet** (planned J5-J6): you watch the databases with the commands below.

It is just one backen with no screen:
The simulator produces realistic events for 3 parkings. Real parking occupancy varies through the day.
The processor validates every message, then updates the live count and status per parking.
It catches duplicates, impossible counters, sudden drops, malformed messages and unknown sensors. Nothing bad is applied silently, and a bad message never stops the pipeline.
Everything is kept as evidence: the DLQ, alerts and ClickHouse history.

Total time: about 10 minutes. Use 4 terminals, all in the repository root. On Windows, open a new terminal after installing Docker so `docker` is on the PATH.

## 0. Preparation (once)

```bash
cp .env.example .env
uv sync
docker compose --env-file .env --profile core down -v    # only needed after the J4 schema change
docker compose --env-file .env --profile core up -d --wait
uv run python scripts/smoke_test.py                      # 3 lines of PASS
```

Always pass `--env-file .env` to `docker compose`.

## 1. Terminal 1: start the processor

```bash
uv run python -m processor
```

It prints one JSON line per batch. Leave it running. Say: "This is the only component that validates and applies events."

## 2. Terminal 2: nominal flow

```bash
uv run python -m simulator run --rate 20 --speedup 1 --seed 42 --duration 120
```

Terminal 1 shows batches with `outcome_APPLIED`. Then, in terminal 3, show both databases:

```bash
docker compose --env-file .env exec -T postgres psql -U cityflow -d cityflow -c "SELECT parking_id, computed_occupancy, status, status_reason FROM parking_live_status"
docker compose --env-file .env exec -T clickhouse clickhouse-client --user cityflow --password cityflow-dev-only --query "SELECT event_type, count() FROM cityflow.sensor_events FINAL GROUP BY 1"
```

Say: "PostgreSQL holds the current state, ClickHouse holds the history."

## 3. Degraded cases (jury-style injection)

Run each in terminal 3 and watch terminal 1. After each one, re-run the `parking_live_status` query above (or the extra queries below).

| Scenario | Command | Expected result |
|---|---|---|
| Duplicates after reconnection | `uv run python scripts/inject_fault.py --parking PERRACHE_01 --type DUPLICATE --count 20` | 20 messages, `outcome_IGNORE: 19`; occupancy rises by exactly 1 |
| Malformed message | `uv run python scripts/inject_fault.py --parking PERRACHE_01 --type MALFORMED` | `MALFORMED_JSON` in the DLQ; the processor keeps running |
| Impossible counter | `uv run python scripts/inject_fault.py --parking PERRACHE_01 --type OVER_CAPACITY` | `QUARANTINE`; status `INCERTAIN` (`IMPOSSIBLE_COUNT`); critical alert; occupancy unchanged |
| Snapshot 0 after a high value | `uv run python scripts/inject_fault.py --parking PERRACHE_01 --type SUDDEN_DROP` | `ANOMALY`; status `INCERTAIN`; occupancy **not** set to 0 |

Extra queries to show the evidence:

```bash
docker compose --env-file .env exec -T postgres psql -U cityflow -d cityflow -c "SELECT reason, outcome, count(*) FROM dlq_events GROUP BY 1, 2"
docker compose --env-file .env exec -T postgres psql -U cityflow -d cityflow -c "SELECT parking_id, type, severity, opened_at, closed_at FROM alerts ORDER BY opened_at"
docker compose --env-file .env exec -T clickhouse clickhouse-client --user cityflow --password cityflow-dev-only --query "SELECT anomaly_type, severity, count() FROM cityflow.anomaly_events FINAL GROUP BY 1, 2"
```

Say: "The bad value is kept as evidence, but never shown as a real occupancy."

## 4. Automatic check of the same scenarios

Stop the simulator first (the checks compare exact counts), keep the processor running:

```bash
uv run python scripts/verify_slice.py
```

It injects the scenarios above, plus a recovery snapshot, and prints 9 PASS lines. Use it as a safety net if a live injection goes wrong.

## 5. Questions the jury may ask

| Question | Answer |
|---|---|
| What if the processor crashes mid-batch? | Nothing is half-written (one PostgreSQL transaction) and Kafka offsets are committed last, so the batch is redelivered and the duplicates are ignored. See [processor-batch-flow.md](processor-batch-flow.md) |
| Why is ClickHouse written once per batch? | It dislikes many tiny inserts (plan D4) |
| Where is the silent-sensor detection? | Not built yet (J5, the watchdog) |

## What this demo does not show yet

Planned for J5 (see the plan, sections 6.3 and 14): the demo timings (short freshness and saturation hold times, set in `.env`), the `FILL` and `RECOVER` faults, and the dashboard. Until then, recovery after an anomaly happens at the next simulator snapshot (every 300 s, `snapshot_interval_seconds` in `simulator/config.yaml`), so use step 4 to show it.

- No dashboard or API (J5-J6), so no City view and no browser alert.
- No silent-sensor detection or durable-saturation alert (J5).
- No Airflow jobs, weather/events or daily consolidation (J6).
- `INCERTAIN` caused by an anomaly clears when a consistent snapshot arrives. The simulator sends one every 5 minutes, so in a live demo use step 4 to show the recovery.
