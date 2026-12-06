-- 1. Source Table: Live GPS Positions (if not already registered in current session)
CREATE TABLE IF NOT EXISTS sydney_transit_positions (
    vehicle_id STRING,
    route_id STRING,
    trip_id STRING,
    latitude DOUBLE,
    longitude DOUBLE,
    speed_kmh DOUBLE,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '15' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'sydney-transit-positions',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-positions-join-consumer',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 2. Source Table: Live Schedule Delay Updates
CREATE TABLE sydney_transit_delays (
    trip_id STRING,
    route_id STRING,
    next_stop_id STRING,
    delay_seconds INT,
    delay_minutes DOUBLE,
    event_time TIMESTAMP(3),
    WATERMARK FOR event_time AS event_time - INTERVAL '15' SECOND
) WITH (
    'connector' = 'kafka',
    'topic' = 'sydney-transit-delays',
    'properties.bootstrap.servers' = 'kafka:29092',
    'properties.group.id' = 'flink-delays-join-consumer',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 3. Sink Table: Enriched Delay Alerts with GPS Location
CREATE TABLE sydney_transit_alerts (
    alert_time TIMESTAMP(3),
    route_id STRING,
    trip_id STRING,
    vehicle_id STRING,
    next_stop_id STRING,
    delay_minutes DOUBLE,
    speed_kmh DOUBLE,
    latitude DOUBLE,
    longitude DOUBLE,
    severity STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'sydney-transit-alerts',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json'
);

-- 4. Stream-to-Stream Interval Join: Match GPS Telemetry with Delay Updates
INSERT INTO sydney_transit_alerts
SELECT
    p.event_time AS alert_time,
    p.route_id,
    p.trip_id,
    p.vehicle_id,
    d.next_stop_id,
    d.delay_minutes,
    p.speed_kmh,
    p.latitude,
    p.longitude,
    CASE
        WHEN d.delay_seconds >= 600 THEN 'CRITICAL_DELAY_10M_PLUS'
        ELSE 'MODERATE_DELAY_3M_PLUS'
    END AS severity
FROM sydney_transit_positions p
JOIN sydney_transit_delays d
    ON p.trip_id = d.trip_id
    AND p.event_time BETWEEN d.event_time - INTERVAL '1' MINUTE AND d.event_time + INTERVAL '1' MINUTE
WHERE d.delay_seconds >= 180;
