# CityFlow

CityFlow is a student-built platform for supervising connected city parkings. Sensors publish entry, exit, occupancy snapshot, and equipment-status events; Kafka carries them to a processor, which will validate and apply them to PostgreSQL and ClickHouse.

**Status (J4):** the frozen event contract, database DDLs, Compose infrastructure, seeded simulator, and fault injector are in place. The processor, API, dashboard, operational Airflow DAGs, and full live-data path are the next roadmap work; publishing an event to Kafka does not yet update parking state or the UI.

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
make simulate SIMULATOR_ARGS="--rate 5 --speedup 1 --seed 42 --duration 30"
```

`make up` starts the `core` profile (Kafka, PostgreSQL, ClickHouse) and creates the Kafka topics. `make smoke` checks those topics, the seeded PostgreSQL reference rows, and the ClickHouse tables. The short simulator command publishes contract-v1 events to Kafka using seed `42`.

To see the records, run this in another terminal:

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
uv run python -m simulator run --rate 5 --speedup 1 --seed 42 --duration 30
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
| `make inject ARGS="..."` | Inject a demo event or simulator-control fault |
| `make test` | Run Ruff lint, Ruff format check, and non-integration pytest with coverage |
| `make test-integration` | Check topics and tables against a running core stack |
| `make contract-schema` | Export the frozen ParkingEvent JSON Schema |
| `make contract-schema-check` | Fail if a fresh schema export differs from the committed file |
| `make reset` | Remove Compose volumes after interactive confirmation; this deletes local stack data |

`make test` runs the same lint, format, and pytest commands used by CI. Integration tests require `make up`; they are excluded from the fast CI test command for now.

## Seeded simulator

The generator is a pure Python core: it reads the parking and sensor CSVs, applies the configurable occupancy curves in `simulator/config.yaml`, and emits deterministic contract-v1 events. The producer is a thin Kafka shell; `--dry-run` avoids Kafka entirely. By default, the simulated clock starts at 06:00 UTC on the current date, so repeated dry-runs on the same day and with the same seed are reproducible.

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

`IMPOSSIBLE_COUNT` requires `--val`; `OVER_CAPACITY` uses the selected parking's capacity. `DUPLICATE --count N` publishes N copies of the same event ID, while `ENTRY --count N` publishes N distinct entries. `MALFORMED` and `INVALID_SCHEMA` deliberately bypass contract validation. `SENSOR_SILENCE` is sent to `simulator-control`, not `parking-events`; a running simulator must receive that control message. For a 25-minute simulated silence, keep the simulator running long enough (for example, `uv run python -m simulator run --rate 5 --speedup 10 --seed 42 --duration 1800`) and send the fault from another terminal.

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

CI runs those checks on pull requests and pushes to `main`, checks JSON Schema freshness, and validates `docker compose --profile full config -q`. The integration smoke test is marked `integration` and checks Kafka topics plus PostgreSQL and ClickHouse tables against the running stack.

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

See [the project plan](docs/CityFlow_project_plan.md), [architecture](docs/architecture.md), [data-quality rules](docs/data-quality-rules.md), [risks](docs/risks.md), and [runbook](docs/runbook.md).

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
processor/               Processor scaffold (planned J4)
scripts/                 Smoke test and fault injector
simulator/               Seeded event generator and Kafka producer
tests/unit/              Contract and simulator tests
tests/integration/       Compose-backed stack smoke test
tests/scenarios/         End-to-end scenario tests (planned)
```
