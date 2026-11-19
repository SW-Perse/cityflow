-- ClickHouse CityFlow DDL. Multi-statement files are safe for docker-entrypoint-initdb.d.
CREATE DATABASE IF NOT EXISTS cityflow;

-- Contract fields are kept in history plus processor ingestion metadata.
-- ReplacingMergeTree is eventual deduplication: identical event_id rows remain
-- until merges and may be visible before then. PostgreSQL processed_events is
-- the strict deduplication ledger; history queries use FINAL to obtain the
-- version chosen for a key.
CREATE TABLE IF NOT EXISTS cityflow.sensor_events
(
    schema_version UInt8,
    event_id String,
    event_time DateTime64(3, 'UTC'),
    parking_id String,
    sensor_id String,
    event_type Enum8('ENTRY' = 1, 'EXIT' = 2, 'SNAPSHOT' = 3, 'SENSOR_STATUS' = 4),
    vehicle_delta Nullable(Int32),
    reported_occupancy Nullable(Int32),
    sensor_status Nullable(Enum8('OK' = 1, 'DEGRADED' = 2, 'OFFLINE' = 3)),
    ingested_at DateTime64(3, 'UTC')
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (parking_id, event_time, event_id);

-- Batch rollups overwrite a whole time bucket with ReplacingMergeTree(version).
-- There are intentionally no materialized views: insert-triggered views would
-- fire for every insert, including re-inserts, and could count the same event twice.
-- Days are UTC days.
-- The orphan bucket problem: if a recompute no longer produces a bucket (e.g. 17:45),
-- the old row (version 1) is never overwritten and remains visible. Day partitions
-- allow REPLACE PARTITION to remove such orphan buckets for the whole UTC day.
CREATE TABLE IF NOT EXISTS cityflow.occupancy_5min
(
    parking_id String,
    bucket_start DateTime64(3, 'UTC'),
    entry_count UInt32,
    exit_count UInt32,
    snapshot_count UInt32,
    max_reported Nullable(Int32),
    last_reported Nullable(Int32),
    saturated_snapshot_count UInt32,
    anomaly_count UInt32,
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (parking_id, bucket_start);

CREATE TABLE IF NOT EXISTS cityflow.occupancy_hourly
(
    parking_id String,
    bucket_start DateTime64(3, 'UTC'),
    entry_count UInt32,
    exit_count UInt32,
    snapshot_count UInt32,
    max_reported Nullable(Int32),
    last_reported Nullable(Int32),
    saturated_snapshot_count UInt32,
    anomaly_count UInt32,
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (parking_id, bucket_start);

-- The future daily job will insert each day's row with a higher version and
-- delete that day's existing rows first.
CREATE TABLE IF NOT EXISTS cityflow.occupancy_daily
(
    parking_id String,
    bucket_start DateTime64(3, 'UTC'),
    entry_count UInt32,
    exit_count UInt32,
    snapshot_count UInt32,
    max_reported Nullable(Int32),
    last_reported Nullable(Int32),
    saturated_snapshot_count UInt32,
    anomaly_count UInt32,
    version UInt64
)
ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMM(bucket_start)
ORDER BY (parking_id, bucket_start);
CREATE TABLE IF NOT EXISTS cityflow.anomaly_events
(
    event_time DateTime64(3, 'UTC'),
    detected_at DateTime64(3, 'UTC'),
    parking_id String,
    sensor_id String DEFAULT '',
    event_id String DEFAULT '',
    anomaly_type String,
    severity Enum8('INFO' = 1, 'WARNING' = 2, 'CRITICAL' = 3),
    details String
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_time)
ORDER BY (parking_id, event_time, anomaly_type, event_id);

-- detected_at is processor clock metadata and is excluded from the deduplication key:
-- it changes across retries while event_time identifies the sensor/anomaly occurrence.
-- Watchdog anomalies have no event, so event_id='' and event_time is the start of the silence.
