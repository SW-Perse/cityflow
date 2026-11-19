# Copilot Instructions — CityFlow

*Place this file at `.github/copilot-instructions.md`. Copilot loads it automatically for the repository.*

## Project in one paragraph

CityFlow is a student project (M2 Data Engineering): a real-time + batch platform that supervises connected city parkings. Parking sensors emit events (`ENTRY`, `EXIT`, `SNAPSHOT`, `SENSOR_STATUS`) into **Kafka**. A single Python **processor** validates, deduplicates and applies them to **PostgreSQL** (reference data, live state) and **ClickHouse** (event history). **Airflow** runs scheduled jobs (weather/events enrichment, daily consolidation). **FastAPI** serves REST + SSE to a dashboard. Full plan: `docs/CityFlow_project_plan.md` (source of truth, follow it).

## Audience and teaching mode

The user is a student who wants to **understand**, not only get code. Therefore:
- Before generating a non-trivial file, say in 2-4 sentences what it is, which part of the project it fulfills, and how it connects to other files.
- Explain any technical term the first time it appears in a chat answer.
- Comments in code explain **why**, not what. Add a short module docstring stating the module's role in the pipeline and its neighbours.
- When there are real alternatives (library, pattern, config), name them and say why you picked yours. Record major choices as short ADRs in `docs/decisions/`.
- After finishing a task, summarise: what was created, how to run/verify it, what it connects to.
- If a request conflicts with the plan or the brief (frozen contract, idempotence, DLQ strategy), say so before acting.

## Stack and versions

- Python 3.12, dependencies managed with `uv` (`pyproject.toml` + `uv.lock`).
- Pydantic v2, `confluent-kafka`, `psycopg` (v3) for PostgreSQL, `clickhouse-connect` for ClickHouse, FastAPI + Uvicorn, `structlog` for logs, `prometheus-client` for metrics, `pytest`, `ruff`.
- Docker Compose with profiles: `core` (Kafka, PostgreSQL, ClickHouse) and `full` (adds Airflow, later app services).
- Pin image and package versions; never use `latest`.

## Repository layout

```
contracts/  infra/(postgres|clickhouse|kafka)  data/reference/  simulator/  scripts/
processor/  airflow/dags/  api/  dashboard/  tests/(unit|integration|scenarios)  docs/
```
Organised by component, not by person. Put code in the right folder; do not create new top-level folders without asking.

## Architecture rules (do not break)

1. **One processor** validates before writing anywhere. Order: parse + contract check → reference check → PostgreSQL transaction (dedup in `processed_events` + guarded state update) → ClickHouse insert → commit Kafka offset (manual commit, last).
2. **Idempotence everywhere.** Never write `counter = counter ± 1` without a dedup guard. Re-processing any message, batch or day must not change results.
3. **`event_id` is deterministic** (`<sensor_id>:<sensor sequence>`). Never generate a fresh UUID when resending an event.
4. **A bad message never crashes the consumer.** Catch, classify with a `DLQReason`, store in the DLQ with raw payload and diagnostics, continue.
5. **Never present "unknown" as 0.** Occupancy of an uncertain parking is `INCERTAIN`; the API/UI must distinguish "0 places" from "no data".
6. **Time:** `event_time` = sensor clock, `ingested_at` = our clock. Silence/freshness use `ingested_at`. All timestamps are timezone-aware UTC.
7. **Rollups are computed in batch (overwrite by time bucket), not with ClickHouse materialized views** (they would double-count re-inserted events).
8. **Airflow is never in the live path.**
9. **The event contract v1 is frozen.** Only additive optional fields, with a `schema_version` bump and a PR approved by the team. Contract and DDL live in `contracts/` and `infra/`.
10. All thresholds (silence, drift, saturation, lateness) are configuration, not hard-coded numbers.

## Coding standards

- Type hints on all functions; `ruff` clean (lint + format); line length 100.
- Configuration through environment variables (`pydantic-settings`), documented in `.env.example`. Never commit secrets or `.env`.
- Logging: `structlog`, JSON, one event per line, include `event_id`, `parking_id`, `outcome` when relevant. No `print` in library code (CLI scripts may print user-facing output).
- Metrics: every pipeline component exposes counters/histograms (events processed, rejected by reason, duplicates, latency, lag).
- Pure logic (validation, state transitions, event generation) is separated from I/O (Kafka, DB) so it can be unit-tested without infrastructure.
- Specific exceptions only; no bare `except:`. A top-level catch-all maps to `PROCESSING_ERROR`.
- SQL: PostgreSQL and ClickHouse dialects differ; state which one a file targets. DDL must be re-runnable where possible (`IF NOT EXISTS`).
- Keep functions small and named after business concepts (`apply_event`, `is_sensor_silent`).

## Testing

- Every PR adds or updates tests. Unit tests must run without Docker (`make test`). Integration tests are marked `@pytest.mark.integration` and need `make up`.
- Required scenarios (brief): occupancy bounds, dedup after reconnection, silence/freshness, replay of a consolidated day, delta-vs-snapshot coherence, end-to-end to the API/UI.
- Simulator is seeded: tests must be deterministic.

## Git and delivery

- Never commit to `main`. Branch names `feat/...`, `fix/...`, `docs/...`. Small PRs, one reviewer who is not the author. Conventional commit messages (`feat(processor): dedup on event_id`).
- CI (`.github/workflows/ci.yml`) must stay green: ruff, pytest (unit), `docker compose config`.
- Update `README.md` and the relevant doc in `docs/` when behavior or commands change.

## Out of scope (do not add)

Real barrier control, payments/tariffs, ML models, citizen-facing app, Kubernetes, multi-broker Kafka. Traffic/public-transport data is a "nice to have" only: use the generic `context_signals` table if ever added.
