# CityFlow architecture

This document describes the target flow in [the project plan](CityFlow_project_plan.md#4-architecture) and identifies what is implemented. The diagram shows planned J5-J6 services as well as the J2 infrastructure and the J4 processor; dashed connections are not yet implemented.

## End-to-end flow

```mermaid
flowchart LR
    Simulator["Seeded simulator (J2)"]
    Injector["scripts/inject_fault.py (J2)"]
    Control["simulator-control"]
    Kafka["Kafka (KRaft)<br/>parking-events"]
    Processor["Single Python processor<br/>(J4)"]
    DLQ["parking-events.dlq"]
    Postgres["PostgreSQL<br/>reference, live state,<br/>dedup, alerts, DLQ, context"]
    ClickHouse["ClickHouse<br/>event history and rollups"]
    Airflow["Airflow<br/>(planned J6)"]
    API["FastAPI REST<br/>(planned J5)"]
    Dashboard["Dashboard, polls every 2 s<br/>(planned J4-J6)"]

    Simulator -->|"contract v1 events; key = parking_id"| Kafka
    Kafka -->|"simulator-control commands"| Control
    Control --> Simulator
    Injector -->|"events, malformed payloads, or control"| Kafka
    Kafka -->|"consume batches; validate and reference-check"| Processor
    Processor -->|"invalid / quarantined payload"| DLQ
    Processor -->|"per batch: one transaction, dedup + guarded state update"| Postgres
    Processor -->|"per batch: one idempotent history insert"| ClickHouse
    Processor -->|"commit offsets once, after both stores"| Kafka
    Airflow -.->|"context + reference refresh"| Postgres
    Airflow -.->|"batch recomputed rollups"| ClickHouse
    Postgres -.-> API
    ClickHouse -.-> API
    API -.->|"REST, polled every 2 s"| Dashboard
```

The processor is the single validation and application point; the [batch flow explained step by step](processor-batch-flow.md) has the detailed diagrams. It works on small batches (up to 500 messages or 1 s). Its planned order is: parse and validate the frozen contract; check parking/sensor references; in one PostgreSQL transaction per batch deduplicate on `event_id` and perform guarded state updates; insert the accepted events into ClickHouse in one batch insert; commit the Kafka offsets last. Bad messages go to the DLQ with their original payload and diagnostics and never abort a batch. Airflow is for scheduled context loading, reference refresh, and batch consolidation, never the live path.

## Compose services and roles

| Compose service | Profile | Role |
|---|---|---|
| `kafka` | `core`, `full` | Single-broker KRaft event broker; host clients use the host listener and Compose clients use the internal listener |
| `kafka-init` | `core`, `full` | Creates `parking-events`, `parking-events.dlq`, and `simulator-control` |
| `postgres` | `core`, `full` | Loads PostgreSQL DDL and reference CSV seed data on an empty volume; target store for reference and live operational state |
| `clickhouse` | `core`, `full` | Loads ClickHouse DDL on an empty volume; target store for event history and batch rollups |
| `airflow-init` | `full` | Initializes Airflow metadata and the development admin user |
| `airflow-webserver` | `full` | Airflow UI and API |
| `airflow-scheduler` | `full` | Schedules Airflow DAGs |

The `core` profile is the default development stack. `full` includes the core services and Airflow. The processor, API, and dashboard are not Compose services yet; their folders currently contain planning/scaffold material rather than a running implementation.

## Folder-to-roadmap map

| Folder | Responsibility | Plan phase |
|---|---|---|
| `.github/` | CI, pull-request workflow, and Copilot contributor guidance | J2, J7 |
| `contracts/` | Frozen event v1, parsing, DLQ reason metadata, and JSON Schema | J2 |
| `infra/kafka/` | Reserved for Kafka configuration; topic provisioning currently lives in `docker-compose.yml` | J2 |
| `infra/postgres/` | PostgreSQL schema and reference-data initialization | J2 |
| `infra/clickhouse/` | ClickHouse schema initialization | J2 |
| `data/reference/` | Seed parking and sensor reference CSVs | J2 |
| `simulator/` | Deterministic event generation and Kafka producer | J2 |
| `scripts/` | Stack smoke test and fault injection | J2; replay tooling is later work |
| `processor/` | Validation, deduplication, state, DLQ (watchdog: J5) | J4 (implemented) |
| `airflow/dags/` | Context/reference jobs and daily consolidation | J5-J6 (example scaffold at J2) |
| `api/` | REST, quality, history and `/metrics` access | J5 (not implemented yet) |
| `dashboard/` | City, Parking, History, Context, and Quality views | J4-J6 (not implemented yet) |
| `tests/` | Unit, integration, and end-to-end scenario coverage | J2-J7 |
| `docs/` | Plan, ADRs, architecture, quality rules, risks, and runbook | J2-J8 |

## Current J2 verification boundary

The current smoke test verifies that Kafka topics, PostgreSQL seed tables/rows, and ClickHouse tables are available. The integration test checks the topics and tables. Neither proves event processing into the databases: the processor, API, and dashboard path is planned work.
