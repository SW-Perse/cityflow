-- Seed reference data from CSV files mounted read-only at /data/reference.

CREATE TEMP TABLE tmp_parkings (
    parking_id TEXT, name TEXT, address TEXT, latitude NUMERIC(9,6),
    longitude NUMERIC(9,6), zone TEXT, capacity INTEGER,
    charging_points INTEGER, alert_threshold_pct INTEGER
);
COPY tmp_parkings FROM '/data/reference/parkings.csv' WITH (FORMAT csv, HEADER true);

INSERT INTO parkings (
    parking_id, name, address, latitude, longitude, zone,
    capacity, charging_points, alert_threshold_pct
)
SELECT parking_id, name, address, latitude, longitude, zone,
       capacity, charging_points, alert_threshold_pct
FROM tmp_parkings
ON CONFLICT (parking_id) DO UPDATE SET
    name = EXCLUDED.name,
    address = EXCLUDED.address,
    latitude = EXCLUDED.latitude,
    longitude = EXCLUDED.longitude,
    zone = EXCLUDED.zone,
    capacity = EXCLUDED.capacity,
    charging_points = EXCLUDED.charging_points,
    alert_threshold_pct = EXCLUDED.alert_threshold_pct;

CREATE TEMP TABLE tmp_sensors (
    sensor_id TEXT, parking_id TEXT, type TEXT, active BOOLEAN
);
COPY tmp_sensors FROM '/data/reference/sensors.csv' WITH (FORMAT csv, HEADER true);

INSERT INTO sensors (sensor_id, parking_id, type, active)
SELECT sensor_id, parking_id, type, active
FROM tmp_sensors
ON CONFLICT (sensor_id) DO UPDATE SET
    parking_id = EXCLUDED.parking_id,
    type = EXCLUDED.type,
    active = EXCLUDED.active;

-- Before the first event, unknown occupancy is INCERTAIN, not 0 places.
-- computed_occupancy is therefore 0 only as a neutral placeholder.
INSERT INTO parking_live_status (
    parking_id, computed_occupancy, reported_occupancy, reported_at,
    status, status_reason, last_event_at, last_event_time, updated_at
)
SELECT parking_id, 0, NULL, NULL,
       'INCERTAIN', 'AWAITING_FIRST_EVENT', NULL, NULL, NOW()
FROM parkings
ON CONFLICT (parking_id) DO NOTHING;