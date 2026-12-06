CREATE TABLE IF NOT EXISTS transit_route_metrics (
    id SERIAL PRIMARY KEY,
    window_start TIMESTAMP NOT NULL,
    window_end TIMESTAMP NOT NULL,
    route_id VARCHAR(50) NOT NULL,
    active_trains INT,
    moving_trains INT,
    avg_speed_kmh DOUBLE PRECISION,
    max_speed_kmh DOUBLE PRECISION,
    congestion_status VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS transit_delay_alerts (
    id SERIAL PRIMARY KEY,
    alert_time TIMESTAMP NOT NULL,
    route_id VARCHAR(50) NOT NULL,
    trip_id VARCHAR(100) NOT NULL,
    vehicle_id VARCHAR(100) NOT NULL,
    next_stop_id VARCHAR(50),
    delay_minutes DOUBLE PRECISION,
    speed_kmh DOUBLE PRECISION,
    latitude DOUBLE PRECISION,
    longitude DOUBLE PRECISION,
    severity VARCHAR(50),
    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX idx_metrics_window ON transit_route_metrics (window_end DESC);
CREATE INDEX idx_alerts_time ON transit_delay_alerts (alert_time DESC);
