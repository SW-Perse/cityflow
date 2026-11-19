# ADR-0005: Single processor with PostgreSQL-first ordering

Status: Accepted (2026-11-19)

## Context

One event must be validated, deduplicated, applied to live state and retained in history. Writing through two independent consumers can reject or distribute the same event inconsistently.

## Decision

Use one processor. Process in this order: contract and reference validation, a PostgreSQL transaction containing deduplication and guarded state update, ClickHouse insert, then manual Kafka offset commit.

## Alternatives considered

- **Two consumers, one per database:** Rejected because separate consumers would have no shared transaction and could apply or retain events inconsistently.
- **ClickHouse Kafka-engine table reading the raw topic:** Rejected because it would bypass the PostgreSQL deduplication ledger and guarded live-state update.
- **Writing ClickHouse first:** Rejected because a ClickHouse success followed by a PostgreSQL failure could leave history without an authoritative processed-event ledger.

## Trade-offs

PostgreSQL and ClickHouse are separate stores, so there is no distributed transaction; consistency comes from ordered processing and idempotent re-insertion. One manual offset commit per message limits throughput, which is acceptable at this project's verified development volume. The processed_events deduplication ledger is purged after N days, so a replay older than that is protected only by eventual ClickHouse deduplication.

## Consequences

PostgreSQL is the strict ordering and deduplication authority. A crash after PostgreSQL and before ClickHouse is healed because Kafka redelivery retries the ClickHouse insert. A crash after ClickHouse and before commit can repeat a PostgreSQL-duplicate event, but strict dedup prevents a live-state double application.

On a redelivered event, the processor still retries the ClickHouse insert. Every ClickHouse table must therefore tolerate re-insertion: sensor_events and anomaly_events use ReplacingMergeTree. anomaly_events also excludes detected_at, which is processor clock metadata, from its key so retries do not create a new identity. A guarded UPDATE that returns no row is routed to the DLQ as IMPOSSIBLE_COUNT, with the database CHECK constraint as the last defence.
