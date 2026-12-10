-- CityFlow operational schema for PostgreSQL.

CREATE TABLE IF NOT EXISTS parkings (
    parking_id VARCHAR(64) PRIMARY KEY,
    name VARCHAR(255) NOT NULL,
    address VARCHAR(500) NOT NULL,
    latitude NUMERIC(9,6) NOT NULL,
    longitude NUMERIC(9,6) NOT NULL,
    zone VARCHAR(128) NOT NULL,
    capacity INTEGER NOT NULL CHECK (capacity > 0),
    charging_points INTEGER NOT NULL DEFAULT 0 CHECK (charging_points >= 0),
    alert_threshold_pct INTEGER NOT NULL DEFAULT 95 CHECK (alert_threshold_pct BETWEEN 1 AND 100)
);
COMMENT ON TABLE parkings IS 'Authoritative parking reference data used for validation and capacity checks.';

CREATE TABLE IF NOT EXISTS sensors (
    sensor_id VARCHAR(64) PRIMARY KEY,
    parking_id VARCHAR(64) NOT NULL REFERENCES parkings(parking_id) ON UPDATE CASCADE,
    type VARCHAR(32) NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    last_seen_at TIMESTAMPTZ,
    last_status VARCHAR(16) CHECK (last_status IS NULL OR last_status IN ('OK','DEGRADED','OFFLINE')),
    last_status_at TIMESTAMPTZ
);
COMMENT ON TABLE sensors IS 'Physical gate reference data and watchdog freshness metadata.';
CREATE INDEX IF NOT EXISTS idx_sensors_parking_id ON sensors(parking_id);
CREATE INDEX IF NOT EXISTS idx_sensors_last_seen_at ON sensors(last_seen_at) WHERE active = TRUE;

CREATE TABLE IF NOT EXISTS parking_live_status (
    parking_id VARCHAR(64) PRIMARY KEY REFERENCES parkings(parking_id) ON UPDATE CASCADE,
    computed_occupancy INTEGER NOT NULL CHECK (computed_occupancy >= 0),
    reported_occupancy INTEGER,
    reported_at TIMESTAMPTZ,
    -- Net ENTRY/EXIT deltas applied since the last occupancy reading (sudden-drop rule).
    delta_since_reported INTEGER NOT NULL DEFAULT 0,
    status VARCHAR(16) NOT NULL CHECK (status IN ('OK', 'SATURE', 'INCERTAIN')),
    status_reason TEXT,
    last_event_at TIMESTAMPTZ,
    last_event_time TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CHECK (reported_occupancy IS NULL OR reported_occupancy >= 0)
);
COMMENT ON TABLE parking_live_status IS 'Authoritative live occupancy and confidence status, one row per parking (primary-key lookups; no extra indexes needed).';

CREATE TABLE IF NOT EXISTS processed_events (
    event_id VARCHAR(128) PRIMARY KEY,
    -- What the processor decided the first time, so a redelivery can heal ClickHouse
    -- without re-sending quarantined events to history.
    outcome VARCHAR(16) NOT NULL DEFAULT 'APPLIED' CHECK (outcome IN ('APPLIED', 'ANOMALY', 'QUARANTINE')),
    reason VARCHAR(64),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
COMMENT ON TABLE processed_events IS 'Transactional PostgreSQL deduplication ledger for processed event IDs.';
CREATE INDEX IF NOT EXISTS idx_processed_events_processed_at ON processed_events(processed_at);

CREATE TABLE IF NOT EXISTS alerts (
    alert_id BIGSERIAL PRIMARY KEY,
    type VARCHAR(64) NOT NULL,
    severity VARCHAR(16) NOT NULL CHECK (severity IN ('INFO', 'WARNING', 'CRITICAL')),
    parking_id VARCHAR(64) NOT NULL REFERENCES parkings(parking_id) ON UPDATE CASCADE,
    opened_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    closed_at TIMESTAMPTZ,
    acknowledged_by VARCHAR(128),
    details JSONB NOT NULL DEFAULT '{}'::JSONB,
    CHECK (closed_at IS NULL OR closed_at >= opened_at)
);
COMMENT ON TABLE alerts IS 'Lifecycle of actionable parking and sensor alerts.';
CREATE UNIQUE INDEX IF NOT EXISTS uq_alert_one_open_per_parking_type
    ON alerts(parking_id, type) WHERE closed_at IS NULL;
CREATE INDEX IF NOT EXISTS idx_alerts_parking_opened ON alerts(parking_id, opened_at DESC);
CREATE INDEX IF NOT EXISTS idx_alerts_opened ON alerts(opened_at DESC) WHERE closed_at IS NULL;

CREATE TABLE IF NOT EXISTS dlq_events (
    dlq_id BIGSERIAL PRIMARY KEY,
    raw_payload BYTEA,
    reason VARCHAR(64) NOT NULL,
    outcome VARCHAR(32),
    detail TEXT,
    topic VARCHAR(255),
    partition INTEGER,
    kafka_offset BIGINT,
    received_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    processor_version VARCHAR(64),
    CHECK (outcome IS NULL OR outcome IN ('IGNORE','REJECT','QUARANTINE','ANOMALY'))
);
COMMENT ON TABLE dlq_events IS 'Quarantine store preserving rejected Kafka payloads and diagnostics.';
CREATE INDEX IF NOT EXISTS idx_dlq_reason ON dlq_events(reason);
CREATE INDEX IF NOT EXISTS idx_dlq_received_at ON dlq_events(received_at DESC);
CREATE INDEX IF NOT EXISTS idx_dlq_topic_partition_offset ON dlq_events(topic, partition, kafka_offset);

CREATE TABLE IF NOT EXISTS context_signals (
    signal_id BIGSERIAL PRIMARY KEY,
    signal_type VARCHAR(64) NOT NULL,
    zone VARCHAR(128) NOT NULL DEFAULT 'CITY',
    signal_key VARCHAR(128) NOT NULL DEFAULT '',
    value JSONB NOT NULL,
    valid_from TIMESTAMPTZ NOT NULL,
    valid_to TIMESTAMPTZ NOT NULL,
    fetched_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    source VARCHAR(255) NOT NULL,
    CHECK (valid_to > valid_from)
);
COMMENT ON TABLE context_signals IS 'Time-bounded weather, event and future mobility context signals.';
CREATE UNIQUE INDEX IF NOT EXISTS uq_context_signal
    ON context_signals(signal_type, zone, signal_key, valid_from, source);
COMMENT ON INDEX uq_context_signal IS 'Makes context-signal DAG retries idempotent. PostgreSQL unique indexes treat NULLs as distinct, so signal_key is NOT NULL with an empty default for weather signals.';
CREATE INDEX IF NOT EXISTS idx_context_signals_lookup
    ON context_signals(signal_type, zone, valid_from, valid_to);

CREATE TABLE IF NOT EXISTS pipeline_runs (
    run_id VARCHAR(128) PRIMARY KEY,
    dag_name VARCHAR(255) NOT NULL,
    status VARCHAR(16) NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    finished_at TIMESTAMPTZ,
    details JSONB NOT NULL DEFAULT '{}'::JSONB,
    CHECK (finished_at IS NULL OR finished_at >= started_at)
);
COMMENT ON TABLE pipeline_runs IS 'Airflow and batch pipeline execution status and diagnostics.';
CREATE INDEX IF NOT EXISTS idx_pipeline_runs_dag_started ON pipeline_runs(dag_name, started_at DESC);