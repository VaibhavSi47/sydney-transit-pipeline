-- 1. Source Table: Reads live GPS telemetry from Kafka
CREATE TABLE sydney_transit_positions (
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
    'properties.group.id' = 'flink-transit-consumer',
    'scan.startup.mode' = 'latest-offset',
    'format' = 'json'
);

-- 2. Sink Table: Writes 1-minute aggregated route metrics back to Kafka
CREATE TABLE sydney_transit_metrics (
    window_start TIMESTAMP(3),
    window_end TIMESTAMP(3),
    route_id STRING,
    active_trains BIGINT,
    moving_trains BIGINT,
    avg_speed_kmh DOUBLE,
    max_speed_kmh DOUBLE,
    congestion_status STRING
) WITH (
    'connector' = 'kafka',
    'topic' = 'sydney-transit-metrics',
    'properties.bootstrap.servers' = 'kafka:29092',
    'format' = 'json'
);

-- 3. Continuous Streaming Job: 1-Minute Tumbling Window Aggregation
INSERT INTO sydney_transit_metrics
SELECT
    window_start,
    window_end,
    route_id,
    COUNT(DISTINCT vehicle_id) AS active_trains,
    COUNT(DISTINCT CASE WHEN speed_kmh > 5.0 THEN vehicle_id END) AS moving_trains,
    ROUND(AVG(speed_kmh), 2) AS avg_speed_kmh,
    ROUND(MAX(speed_kmh), 2) AS max_speed_kmh,
    CASE
        WHEN AVG(speed_kmh) < 15.0 AND COUNT(DISTINCT vehicle_id) >= 3 THEN 'SLOW_OR_CONGESTED'
        ELSE 'NORMAL'
    END AS congestion_status
FROM TABLE(
    TUMBLE(TABLE sydney_transit_positions, DESCRIPTOR(event_time), INTERVAL '1' MINUTE)
)
GROUP BY window_start, window_end, route_id;
