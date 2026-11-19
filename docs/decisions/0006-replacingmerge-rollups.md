# ADR-0006: ReplacingMergeTree and batch recomputed rollups

Status: Accepted (2026-11-19)

## Context

Sensor history can receive redelivered events, and five-minute, hourly and daily aggregates must remain idempotent when a period is replayed.

## Decision

Store raw sensor history in ReplacingMergeTree. Deduplication is keyed by `(parking_id, event_time, event_id)`, not by event_id alone. Use batch jobs to recompute and overwrite rollup buckets by `(parking_id, bucket_start)` with a versioned ReplacingMergeTree.

For rollups, use option C, aggregate what was observed. Each 5-minute, hourly or daily row records `entry_count`, `exit_count`, `snapshot_count`, `max_reported`, `last_reported`, `saturated_snapshot_count`, `anomaly_count`, and `version`. `max_reported` and `last_reported` are NULL when there was no snapshot in the bucket, never 0. Five-minute and hourly tables are partitioned by UTC day and replaced with REPLACE PARTITION from a staging table. The replacement behaviour was verified on ClickHouse 24.8 in Brick 4. The daily table is partitioned by month; its future batch job will use a higher version and delete that day's rows before inserting replacements. Do not use insert-triggered materialized views.

## Alternatives considered

- **Materialized views / SummingMergeTree:** Rejected because insert-triggered views fire on every insert, so a re-inserted event would be counted twice.
- **Option A, rebuild occupancy from snapshots and deltas:** Rejected because it implements the state machine a second time and may show a history the operator never observed.
- **Option B, store occupancy_after on the processor:** Rejected because the frozen value can be wrong after redelivery or replay.
- **Monthly partitions for 5-minute/hourly rollups:** Rejected because they cannot replace only one UTC day.

## Trade-offs

Reads need FINAL for ReplacingMergeTree results. The rollup curve shows REPORTED values rather than computed values. Saturated time is approximated by `saturated_snapshot_count * snapshot_interval` and needs regular snapshots. A wrong reading such as 0 is still stored, so the UI must use anomaly_count. Rollup partitions are UTC days, so the UI converts timestamps to Europe/Paris. The batch job must read parking capacity and threshold from PostgreSQL.

The orphan-bucket problem occurs when a recompute no longer produces a bucket: for example, a 17:45 bucket may disappear after the recompute, while its old version 1 row remains visible. REPLACE PARTITION solves this by replacing the full UTC-day partition with rows from a staging recompute, removing buckets that are absent from the recomputed set.

Not verified yet: behaviour of REPLACE PARTITION when the staging table has no rows for that day.

## Consequences

Historical raw-event deduplication is eventual, so analytical queries use FINAL. Rollups are rerunnable because recomputation replaces bucket content rather than accumulating on every insert. 5-minute and hourly tables support replacing one UTC day; daily replacements require a future delete-then-insert batch job and monthly partitions.
