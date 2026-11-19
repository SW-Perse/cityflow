# ADR-0008: Init scripts instead of migration tooling

Status: Accepted (2026-11-19)

## Context

The init scripts for both databases run only on an empty volume. The project brief requires a reproducible local schema and seed data at first start.

## Decision

Database DDL lives in infra/*/init and is edited in place. PostgreSQL and ClickHouse initialize their schemas and seed data as their volumes are first created.

## Alternatives considered

- **Alembic:** Rejected because it adds a Python migration tool and an extra migration step before first start; learning both its workflow and PostgreSQL migrations would add learning time within the approximately six-session project.
- **Flyway:** Rejected because it adds another migration tool and requires a migration baseline and execution step; that overhead is disproportionate for the brief's empty-volume local initialization.

## Trade-offs

Init scripts avoid migration tooling and keep first-start setup straightforward, but they do not preserve or transform existing database contents. Any teammate changing DDL must coordinate a volume reset and the project has no automatic migration history.

## Consequences

Any DDL change requires `docker compose --profile core down -v` followed by `docker compose --profile core up -d`. Every teammate must reset volumes after a DDL merge. No data survives a schema change. Revisit this decision when data worth keeping exists.
