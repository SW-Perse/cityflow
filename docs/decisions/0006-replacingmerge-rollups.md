# ADR-0006: ReplacingMergeTree and batch recomputed rollups

Status: Accepted (2026-11-19)

## Context

Sensor history can receive redelivered events, and five-minute, hourly and daily aggregates must remain idempotent when a period is replayed.

## Options considered

- **Materialized views / SummingMergeTree** — Pro: aggregation happens automatically after inserts. Con: insert-triggered views fire on every insert, including a re-inserted duplicate, so events can be double-counted.
- **Option A, rebuild occupancy from snapshots and deltas** — Pro: it derives one authoritative occupancy history. Con: it implements the state machine a second time and may show a history the operator never observed.
- **Option B, processor stores occupancy_after** — Pro: each event carries its resulting occupancy. Con: the frozen value can be wrong after redelivery or replay and does not record only what a source observed.
- **Monthly partitions for 5-minute/hourly rollups** — Pro: fewer partitions and simpler monthly lifecycle. Con: a recomputed UTC day cannot replace just that day.
- **Option C, aggregate what was observed** — Pro: rollups record observed entries, exits, snapshots and anomalies without recomputing a hidden occupancy history. Con: the UI must interpret nullable reported values and anomaly_count explicitly.

## Decision

Store raw sensor history in ReplacingMergeTree. Deduplication is keyed by `(parking_id, event_time, event_id)`, not by event_id alone. Use batch jobs to recompute and overwrite rollup buckets by `(parking_id, bucket_start)` with a versioned ReplacingMergeTree.

Each 5-minute, hourly or daily row records `entry_count`, `exit_count`, `snapshot_count`, `max_reported`, `last_reported`, `saturated_snapshot_count`, `anomaly_count`, and `version`. `max_reported` and `last_reported` are NULL when there is no usable reading (no snapshot, or only null snapshots) in the bucket, never 0. Five-minute and hourly tables are partitioned by UTC day and replaced with REPLACE PARTITION from a staging table. The replacement behaviour was verified manually on 2026-11-19 on ClickHouse 24.8. The daily table is partitioned by month; its future batch job will use a higher version and delete that day's rows before inserting replacements.

## Consequences

Benefits:

- Re-inserted events do not change the raw or rollup key identity.
- Recomputed buckets can replace old content rather than accumulate duplicates.
- REPLACE PARTITION removes orphan buckets for a complete UTC day.

Costs and known limits:

- Reads need FINAL for ReplacingMergeTree results.
- The rollup curve shows REPORTED values, not computed ones.
- Saturated time is approximated as `saturated_snapshot_count * snapshot_interval` and needs regular snapshots.
- A wrong reading such as 0 is still stored, so the UI must use anomaly_count.
- Rollup partitions are UTC days, so the UI converts timestamps to Europe/Paris.
- The batch job must read capacity and threshold from PostgreSQL.
- Day partitions create many small partitions; this is fine for 3 parkings today but may need reconsideration at scale.
- The orphan-bucket problem occurs when a recompute no longer produces a bucket: for example, a 17:45 bucket can disappear after a recompute while its old version 1 row remains visible. REPLACE PARTITION replaces the full UTC-day partition with the staging recompute and removes absent buckets.
- Not decided yet: how often rollups run (nightly or every few minutes).
- Not decided yet: the snapshot interval used to interpret saturated time.
- Not decided yet : whether occupancy_daily uses UTC days or Europe/Paris days
- Not verified yet: behaviour of REPLACE PARTITION when the staging table has no rows for that day.

## Related

- Plan §4.3 D5–D6
- `infra/clickhouse/init/01_cityflow_tables.sql`
- `infra/postgres/init/01_schema.sql`