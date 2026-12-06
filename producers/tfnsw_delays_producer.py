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
TFNSW_DELAYS_URL = "https://" + "api.transport.nsw.gov.au/v2/gtfs/realtime/sydneytrains"
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
DELAYS_TOPIC = "sydney-transit-delays"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8")
)

def fetch_and_publish_delays():
    headers = {
        "Authorization": f"apikey {API_KEY}",
        "Accept": "application/x-google-protobuf"
    }
    response = requests.get(TFNSW_DELAYS_URL, headers=headers, timeout=10)

    if response.status_code != 200 or response.content[:1] in (b"{", b"<"):
        print(f"[API ERROR] Status {response.status_code}: {response.text[:200]}")
        return

    feed = gtfs_realtime_pb2.FeedMessage()
    feed.ParseFromString(response.content)

    count = 0
    for entity in feed.entity:
        if not entity.HasField("trip_update"):
            continue

        tu = entity.trip_update
        trip_id = tu.trip.trip_id
        route_id = tu.trip.route_id or "UNKNOWN"
        if not trip_id:
            continue

        # Find the latest reported delay (in seconds) across upcoming stops
        delay_seconds = 0
        next_stop_id = "UNKNOWN"
        for stu in tu.stop_time_update:
            if stu.HasField("arrival") and stu.arrival.HasField("delay"):
                delay_seconds = stu.arrival.delay
                next_stop_id = stu.stop_id
                break
            elif stu.HasField("departure") and stu.departure.HasField("delay"):
                delay_seconds = stu.departure.delay
                next_stop_id = stu.stop_id
                break

        event = {
            "trip_id": trip_id,
            "route_id": route_id,
            "next_stop_id": next_stop_id,
            "delay_seconds": delay_seconds,
            "delay_minutes": round(delay_seconds / 60.0, 2),
            "event_time": datetime.fromtimestamp(
                tu.timestamp or time.time(), tz=timezone.utc
            ).strftime("%Y-%m-%d %H:%M:%S")
        }

        producer.send(DELAYS_TOPIC, key=trip_id, value=event)
        count += 1

    producer.flush()
    print(f"[{datetime.now().strftime('%H:%M:%S')}] Published {count} live trip delay updates.")

if __name__ == "__main__":
    if not API_KEY:
        raise ValueError("Missing TFNSW_API_KEY in .env file!")
    print("Streaming TfNSW Sydney Trains Trip Delays -> Kafka...")
    while True:
        try:
            fetch_and_publish_delays()
        except Exception as e:
            print(f"[WARN] Error polling TfNSW delays: {e}")
        time.sleep(15)
