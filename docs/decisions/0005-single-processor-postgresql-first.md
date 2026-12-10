# ADR-0005: Single processor with PostgreSQL-first ordering

Status: Accepted (2026-11-19)

## Context

One event must be validated, deduplicated, applied to live state and retained in history. Writing through two independent consumers can reject or distribute the same event inconsistently.

## Options considered

- **Two consumers, one per database** — Pro: teams can scale database-specific consumers independently. Con: they can apply or distribute the same event inconsistently, with no shared transaction or single commit point.
- **ClickHouse Kafka-engine table reading the raw topic** — Pro: history can ingest the topic directly. Con: it bypasses contract and state rejection, so invalid events and duplicates would reach history before the processor rejects them.
- **Write ClickHouse first** — Pro: history is written before PostgreSQL state processing. Con: duplicates and out-of-bound events would reach history before they are rejected, and a later PostgreSQL failure would leave history without a completed processor transaction.
- **PostgreSQL first, ClickHouse second, Kafka commit last** — Pro: contract and reference checks are applied once, PostgreSQL is the strict deduplication and state authority, and ClickHouse is retried after redelivery. Con: the stores have no distributed transaction and throughput is limited by one manual offset commit per message.

## Decision

Use one processor. Process in this order: contract and reference validation, a PostgreSQL transaction containing deduplication and guarded state update, ClickHouse insert, then manual Kafka offset commit.

## Consequences

Benefits:

- Contract and state rules run in one place with one commit point.
- PostgreSQL provides exact deduplication and guarded live-state updates.
- Kafka redelivery retries the ClickHouse insert after a crash between PostgreSQL and ClickHouse.

Costs and known limits:

- PostgreSQL and ClickHouse are separate stores, so there is no distributed transaction. Consistency comes from ordered processing and idempotent re-insertion.
- One manual offset commit per message limits throughput, which is acceptable at this project's expected simulated volume (not measured).
- The processed_events ledger is purged after N days, so replay older than that is protected only by ClickHouse's eventual deduplication.
- On a redelivered event, the processor still retries the ClickHouse insert. sensor_events and anomaly_events therefore use ReplacingMergeTree; anomaly_events excludes detected_at from its key because detected_at is processor-clock metadata.
- A guarded UPDATE that returns no row is routed to the DLQ as IMPOSSIBLE_COUNT, with the database CHECK constraint as the last defence.

## Related

- Plan §4.3 D1–D4
- `contracts/dlq.py`
- `infra/postgres/init/01_schema.sql`
- `infra/clickhouse/init/01_cityflow_tables.sql`