import json
import os
import pg8000.native
from dotenv import load_dotenv
from kafka import KafkaConsumer

load_dotenv()

KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")

def main():
    conn = pg8000.native.Connection(
        user="transit_user",
        password="transit_password",
        host="localhost",
        port=5432,
        database="sydney_transit"
    )

    consumer = KafkaConsumer(
        "sydney-transit-metrics",
        "sydney-transit-alerts",
        bootstrap_servers=KAFKA_BROKER,
        auto_offset_reset="earliest",
        group_id="postgres-sink-group",
        value_deserializer=lambda m: json.loads(m.decode("utf-8"))
    )

    print("Listening to Flink output topics -> Writing to PostgreSQL...")
    for msg in consumer:
        data = msg.value
        try:
            if msg.topic == "sydney-transit-metrics":
                conn.run(
                    """
                    INSERT INTO transit_route_metrics
                    (window_start, window_end, route_id, active_trains, moving_trains, avg_speed_kmh, max_speed_kmh, congestion_status)
                    VALUES (:ws, :we, :rid, :at, :mt, :avg_s, :max_s, :cs)
                    """,
                    ws=data["window_start"],
                    we=data["window_end"],
                    rid=data["route_id"],
                    at=data["active_trains"],
                    mt=data["moving_trains"],
                    avg_s=data["avg_speed_kmh"],
                    max_s=data["max_speed_kmh"],
                    cs=data["congestion_status"]
                )
                print(f"[DB METRIC] Saved {data['route_id']} (Avg: {data['avg_speed_kmh']} km/h)")

            elif msg.topic == "sydney-transit-alerts":
                conn.run(
                    """
                    INSERT INTO transit_delay_alerts
                    (alert_time, route_id, trip_id, vehicle_id, next_stop_id, delay_minutes, speed_kmh, latitude, longitude, severity)
                    VALUES (:at, :rid, :tid, :vid, :nsid, :dm, :spd, :lat, :lon, :sev)
                    """,
                    at=data["alert_time"],
                    rid=data["route_id"],
                    tid=data["trip_id"],
                    vid=data["vehicle_id"],
                    nsid=data["next_stop_id"],
                    dm=data["delay_minutes"],
                    spd=data["speed_kmh"],
                    lat=data["latitude"],
                    lon=data["longitude"],
                    sev=data["severity"]
                )
                print(f"[DB ALERT] Saved {data['route_id']} delay ({data['delay_minutes']} mins) -> {data['severity']}")
        except Exception as e:
            print(f"[DB WARN] Failed to insert row: {e}")

if __name__ == "__main__":
    main()
