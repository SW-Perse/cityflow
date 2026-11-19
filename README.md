# CityFlow

CityFlow supervises connected city parkings in real time and historically.
Parking sensors publish entries, exits, snapshots, and equipment status.
Kafka carries events to one processor that validates, deduplicates, and quarantines bad data.
PostgreSQL holds live state and ClickHouse holds analytical history.
The J2 foundation makes this stack reproducible before the processor and dashboard are added.

## Prerequisites

- Docker Desktop or Docker Engine with Compose v2
- Python 3.12
- `uv`
- `make` on Linux/macOS, or the equivalent commands on Windows

## Quick start in 15 minutes

```bash
cp .env.example .env
make install
make up
make ps
```

Docker Compose loads `.env.example` defaults when no `.env` is present. Copy `.env.example` to `.env` to customize local ports or dev-only credentials. The core profile starts Kafka, PostgreSQL and ClickHouse; PostgreSQL initializes the Airflow metadata role/database on an empty volume. Because init scripts run only on empty volumes, run `make reset` after schema changes.

## Common commands

```bash
make help
make up-full
make logs
make topics
make test
make contract-schema
make lint
make down
make reset
```

## Repository layout

The repository follows the component layout defined in [the CityFlow project plan](docs/CityFlow_project_plan.md):

```text
contracts/
infra/postgres/
infra/clickhouse/
infra/kafka/
data/reference/
simulator/
scripts/
processor/
airflow/dags/
api/
dashboard/
tests/unit/
tests/integration/
tests/scenarios/
docs/
```

See [docs/](docs/) for the plan and design documentation.
