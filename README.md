# CityFlow

CityFlow is a student-built platform for supervising connected city parkings. Sensors publish entry, exit, occupancy snapshot, and equipment-status events; Kafka carries them to a processor, which will validate and apply them to PostgreSQL and ClickHouse.

**Status (J4):** the frozen event contract, database DDLs, Compose infrastructure, seeded simulator, fault injector, and the **stream processor** are in place: simulator events flow through Kafka into PostgreSQL (live state, dedup ledger, alerts, DLQ) and ClickHouse (history, anomalies). Not built yet: the silence watchdog (J5), the API and dashboard (J5-J6), the Airflow DAGs and the daily consolidation (J6).

## Prerequisites

| Tool | Required version / capability |
|---|---|
| Git | Needed to clone and contribute |
| Docker Desktop, or Docker Engine | Docker Compose plugin (`docker compose`); the local hand-over was checked with Compose 5.6.1 |
| Python | 3.12.x; the project requires `>=3.12,<3.13` (`.python-version` is 3.12.16) |
| uv | Dependency manager; hand-over checks used uv 0.13.9 and the committed `uv.lock` |
| GNU Make | Needed for the `make` shortcuts on Linux/macOS; use the PowerShell equivalents below on Windows without Make |

The default host ports are Kafka `9092`, PostgreSQL `5432`, ClickHouse HTTP `8123`, ClickHouse native `9000`, and Airflow `8080` (full profile). Change them in your ignored local `.env` if another application already uses a port.

## Quick start (under 15 minutes)

After the GitHub repository has been created, replace `<repository-url>` with its clone URL:

```bash
git clone <repository-url>
cd cityflow
cp .env.example .env
make install
make up
make smoke
make processor          # leave it running; it prints one JSON log line per batch
```

In a second terminal, publish a short simulated stream and check the result:

```bash
make simulate SIMULATOR_ARGS="--rate 5 --speedup 1 --seed 42 --duration 30"
```

`make up` starts the `core` profile (Kafka, PostgreSQL, ClickHouse) and creates the Kafka topics. `make smoke` checks those topics, the seeded PostgreSQL reference rows, and the ClickHouse tables. `make processor` consumes `parking-events`, validates every message, updates PostgreSQL and ClickHouse, and sends unusable messages to the DLQ. The simulator publishes contract-v1 events to Kafka using seed `42`.

**After pulling the J4 schema change**, recreate the local database volumes once (the init scripts only run on an empty volume; the processor refuses to start on an outdated schema and tells you so):

```bash
docker compose --profile core down -v
make up
```

To see the live parking state and the quality tables:

```bash
docker compose --env-file .env --profile core exec postgres psql -U cityflow -d cityflow -c "SELECT parking_id, computed_occupancy, status, status_reason FROM parking_live_status"
docker compose --env-file .env --profile core exec postgres psql -U cityflow -d cityflow -c "SELECT reason, outcome, count(*) FROM dlq_events GROUP BY 1, 2"
docker compose --env-file .env --profile core exec clickhouse clickhouse-client --user cityflow --password cityflow-dev-only --query "SELECT event_type, count() FROM cityflow.sensor_events FINAL GROUP BY 1"
```

With the processor running and the simulator **stopped**, `make verify` injects the plan's scenarios (duplicates, malformed message, impossible counter, sudden drop, recovery) and checks both databases.

To see the raw Kafka records, run this in another terminal:

```bash
docker compose --env-file .env --profile core exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic parking-events --from-beginning --property print.key=true --property key.separator=:
```

The message key is the `parking_id`. Stop the consumer with `Ctrl+C`.

### Windows PowerShell without GNU Make

Run these commands from the repository root:

```powershell
Copy-Item .env.example .env
uv sync
docker compose --env-file .env --profile core up -d --wait
uv run python scripts/smoke_test.py
uv run python -m processor            # terminal 1: leave running
uv run python -m simulator run --rate 5 --speedup 1 --seed 42 --duration 30   # terminal 2
uv run python scripts/verify_slice.py # processor running, simulator stopped
```

To consume events from another PowerShell terminal:

```powershell
docker compose --env-file .env --profile core exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server kafka:29092 --topic parking-events --from-beginning --property print.key=true --property key.separator=:
```

`.env.example` contains development-only values, not production credentials. `.env` is ignored by Git. The Makefile uses `.env` when present and falls back to `.env.example`.

## Common commands

| Command | Purpose |
|---|---|
| `make help` | Show Make targets |
| `make install` | Sync Python dependencies |
| `make up` / `make down` | Start or stop the core profile |
| `make up-full` | Start core plus Airflow |
| `make ps` / `make logs` | Inspect services or follow their logs |
| `make topics` | List Kafka topics |
| `make smoke` | Check required topics, seeded reference rows, and ClickHouse tables |
| `make simulate` | Publish the seeded simulator stream (default duration: 300 seconds) |
| `make processor` | Run the stream processor (`PROCESSOR_LOG_LEVEL=DEBUG` logs every event) |
| `make verify` | Inject the plan's fault scenarios and check PostgreSQL and ClickHouse |
| `make inject ARGS="..."` | Inject a demo event or simulator-control fault |
| `make test` | Run Ruff lint, Ruff format check, and non-integration pytest with coverage |
| `make test-integration` | Check topics and tables against a running core stack |
| `make contract-schema` | Export the frozen ParkingEvent JSON Schema |
| `make contract-schema-check` | Fail if a fresh schema export differs from the committed file |
| `make reset` | Remove Compose volumes after interactive confirmation; this deletes local stack data |

`make test` runs the same lint, format, and pytest commands used by CI. Integration tests require `make up`; they are excluded from the fast CI test command for now.

## Seeded simulator

The generator is a pure Python core: it reads the parking and sensor CSVs, applies the configurable occupancy curves in `simulator/config.yaml`, and emits deterministic contract-v1 events. The producer is a thin Kafka shell; `--dry-run` avoids Kafka entirely. Clock: when publishing to Kafka, the simulated clock starts at the current time (with `--speedup N` it starts earlier, so it reaches the wall clock when the run ends and never emits events from the future, which the processor rejects). This keeps simulator events and the fault injector, which stamps events with the current time, on one timeline. `--dry-run` starts at 06:00 UTC on the current date so repeated dry-runs with the same seed are reproducible; pass `--start-time` for a reproducible live run. Events older than 24 hours are treated as late history by the processor (stored in ClickHouse, not applied to live state).

```bash
# Dry-run; safe before Docker is started
uv run python -m simulator run --dry-run --duration 10 --seed 42

# Publish a short stream after make up
make simulate SIMULATOR_ARGS="--rate 5 --speedup 1 --seed 42 --duration 30"

# Restrict generation or set an explicit reproducible clock
uv run python -m simulator run --parkings PERRACHE_01 --start-time 2026-11-30T06:00:00Z --duration 30 --seed 42
```

To publish the default five-minute stream, run `make simulate`. If the consumer is running, its output will show event keys and JSON records.

## Fault injection

The injector validates parking and sensor IDs against the reference CSVs. Injected event IDs retain the frozen `<sensor_id>:<sequence>` contract shape. Their sequence numbers use a reserved range starting at `2^128` (plus the current timestamp), which avoids collisions with the simulator's sequence numbers; duplicate mode intentionally reuses the same ID to demonstrate idempotence.

```bash
make inject ARGS="--list"
make inject ARGS="--parking PERRACHE_01 --type SUDDEN_DROP"
make inject ARGS="--parking PERRACHE_01 --type IMPOSSIBLE_COUNT --val 9999"
make inject ARGS="--parking PERRACHE_01 --type OVER_CAPACITY"
make inject ARGS="--parking PERRACHE_01 --type ENTRY --count 50"
make inject ARGS="--parking PART_DIEU_01 --type DUPLICATE --count 20"
make inject ARGS="--parking PERRACHE_01 --type MALFORMED"
make inject ARGS="--parking PERRACHE_01 --type INVALID_SCHEMA"
make inject ARGS="--sensor GATE_A_02 --type SENSOR_SILENCE --duration 1500"
```

Without Make, run the script directly:

```bash
uv run python scripts/inject_fault.py --parking PERRACHE_01 --type IMPOSSIBLE_COUNT --val 9999
```

`IMPOSSIBLE_COUNT` requires `--val`; `OVER_CAPACITY` uses the selected parking's capacity. `DUPLICATE --count N` publishes N copies of one +1 ENTRY with the same event ID (occupancy must rise by exactly 1), while `ENTRY --count N` publishes N distinct entries. `MALFORMED` and `INVALID_SCHEMA` deliberately bypass contract validation. `SENSOR_SILENCE` is sent to `simulator-control`, not `parking-events`; a running simulator must receive that control message. For a 25-minute simulated silence, keep the simulator running long enough (for example, `uv run python -m simulator run --rate 5 --speedup 10 --seed 42 --duration 1800`) and send the fault from another terminal.

## Tests and CI

```bash
make test
make up
make test-integration
```

The fast test target runs:

```bash
uv run ruff check .
uv run ruff format --check .
uv run pytest -m "not integration" --cov=. --cov-report=term-missing:skip-covered
```

CI runs those checks on pull requests and pushes to `main`, checks JSON Schema freshness, and validates `docker compose --profile full config -q`. Tests marked `integration` need Docker-backed services and are excluded from the fast CI command: the stack smoke test needs `make up`, and the processor tests (`tests/integration/test_processor_*.py`) need only PostgreSQL. They create a throwaway database from the project's own DDL. To run them against another PostgreSQL, set `PROCESSOR_TEST_ADMIN_DSN` to a superuser connection string.

## Troubleshooting

### A port is already in use

Edit the relevant host port in `.env`, then recreate the affected service:

| Service | `.env` setting |
|---|---|
| Kafka host listener | `KAFKA_HOST_PORT` |
| PostgreSQL | `POSTGRES_PORT` |
| ClickHouse HTTP / native | `CLICKHOUSE_HTTP_PORT` / `CLICKHOUSE_NATIVE_PORT` |
| Airflow web UI | `AIRFLOW_PORT` |

Check `docker compose --env-file .env --profile core ps` and `make logs`. A port change does not require deleting volumes; do not use `make reset` just to resolve a port conflict.

### Docker is slow or containers become unhealthy

Start only the core profile with `make up`; Airflow is heavier and is only needed for DAG work. If the core stack still cannot become healthy, increase the memory available to Docker Desktop, then inspect `make ps` and `make logs`. The project sets no hard Docker memory limit because laptop allocations vary.

### Kafka connects from one place but not another

The broker advertises different listener addresses for host and container clients:

- From the host: `localhost:${KAFKA_HOST_PORT}` (default `localhost:9092`).
- From a Compose container: `kafka:${KAFKA_INTERNAL_PORT}` (default `kafka:29092`).

Do not use `localhost:29092` from the host or `localhost:9092` from another container. The console-consumer example runs inside the Kafka container and therefore uses `kafka:29092`.

### Topics or tables are missing after a schema change

The database initialization scripts run only when their data volumes are empty. First inspect service health and logs. If a local development volume must be rebuilt, `make reset` removes **all** CityFlow volumes after confirmation; this deletes local database state. Then run `make up` again.

## Contribution workflow

- Work on short-lived branches such as `feat/processor-dedup`, `fix/simulator-clock`, or `docs/runbook`.
- Do not commit directly to `main`; open a pull request and request review from someone who is not the author.
- Keep contract v1 frozen. Contract changes must be additive, optional, include a schema-version bump, and be approved by the team. DDL changes also require team review.
- Use Conventional Commit messages, for example `feat(processor): dedup on event_id` or `docs: add stack troubleshooting`.
- Include the focused tests and relevant documentation with each change; merge only when required checks are green.

See [the demo script](docs/demo.md), [the project plan](docs/CityFlow_project_plan.md), [architecture](docs/architecture.md), [data-quality rules](docs/data-quality-rules.md), [risks](docs/risks.md), and [runbook](docs/runbook.md).

## Repository layout

```text
.github/                 CI workflow and repository guidance
airflow/dags/            Airflow DAGs (empty until the J6 context and consolidation DAGs)
api/                     API scaffold (planned J5)
contracts/               Frozen event model, parser, DLQ reasons, JSON Schema
dashboard/               Dashboard scaffold (planned J4-J6)
data/reference/          Seed parking and sensor CSVs
docs/                    Project plan, runbook, risks, architecture, and ADRs
infra/                   PostgreSQL/ClickHouse DDL and init scripts
processor/               Stream processor: batch loop, rules, PostgreSQL transaction, ClickHouse, DLQ
scripts/                 Smoke test, fault injector, live slice verifier
simulator/               Seeded event generator and Kafka producer
tests/unit/              Contract, simulator and processor tests
tests/integration/       Compose smoke test and processor tests against a real PostgreSQL
tests/scenarios/         End-to-end scenario tests (planned)
```
