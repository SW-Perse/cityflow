# ADR-0007: Init scripts instead of migration tooling

Status: Accepted (2026-11-19)

## Context

The init scripts for both databases run only on an empty volume. The project brief requires a reproducible local schema and seed data at first start.

## Options considered

- **Alembic** — Pro: Python-based, versioned migrations can evolve a PostgreSQL schema over time. Con: it adds a migration tool and an extra step before first start, with learning time that is significant within approximately six project sessions.
- **Flyway** — Pro: SQL migrations and a schema history provide a conventional migration workflow. Con: it adds a separate tool and requires a migration baseline and execution step, which is disproportionate for empty-volume local initialization in this project.
- **Database init scripts** — Pro: DDL stays beside Docker initialization and runs automatically on first start. Con: existing volumes are not migrated and every schema change requires a reset.

## Decision

Database DDL lives in infra/*/init and is edited in place. PostgreSQL and ClickHouse initialize their schemas and seed data as their volumes are first created.

## Consequences

Benefits:

- First-start setup is reproducible and requires no migration tool.
- Teammates can inspect the DDL used for a clean database directly in the repository.

Costs and known limits:

- Init scripts run only on empty volumes.
- Every teammate must reset volumes after a DDL merge.
- No data survives a schema change.
- `down -v` also wipes Kafka data and Airflow metadata

## Related

- `docker-compose.yml`
- `infra/postgres/init/`
- `infra/clickhouse/init/`