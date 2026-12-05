import os
os.environ["PROTOCOL_BUFFERS_PYTHON_IMPLEMENTATION"] = "python"

import json
import time
from datetime import datetime, timezone
import requests
from dotenv import load_dotenv
from google.transit import gtfs_realtime_pb2
from kafka import KafkaProducer

load_dotenv()

API_KEY = (os.getenv("TFNSW_API_KEY") or "").strip()
TFNSW_URL = "https://api.transport.nsw.gov.au/v2/gtfs/vehiclepos/sydneytrains"
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
TOPIC_NAME = os.getenv("TOPIC_NAME", "sydney-transit-positions")

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def fetch_and_publish():
    headers = {
        "Authorization": f"apikey {API_KEY}",
        "Accept": "application/x-google-protobuf"
    }
    response = requests.get(TFNSW_URL, headers=headers, timeout=10)

    if response.status_code != 200 or response.content[:1] in (b"{", b"<"):
        print(f"[API ERROR] Status {response.status_code}: {response.text[:300]}")
        return

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)

    count = 0
    for entity in feed.entity:
        if not entity.HasField("vehicle"):
            continue

        v = entity.vehicle
        event = {
            "vehicle_id": v.vehicle.id or entity.id,
            "route_id": v.trip.route_id or "UNKNOWN",
            "trip_id": v.trip.trip_id or "UNKNOWN",
            "latitude": round(v.position.latitude, 6),
            "longitude": round(v.position.longitude, 6),
            "speed_kmh": round(v.position.speed * 3.6, 2),
            "event_time": datetime.fromtimestamp(
                v.timestamp or time.time(), tz=timezone.utc
            ).strftime("%Y-%m-%d %H:%M:%S")
        }

        producer.send(TOPIC_NAME, key=event["route_id"], value=event)
        count += 1

    producer.flush()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Published {count} live Sydney Trains events.")

if __name__ == "__main__":
    if not API_KEY:
        raise ValueError("Missing TFNSW_API_KEY in .env file!")
    print("Streaming TfNSW Sydney Trains -> Kafka...")
    while True:
        try:
            fetch_and_publish()
        except Exception as e:
            print(f"[WARN] Error polling TfNSW: {e}")
        time.sleep(15)
