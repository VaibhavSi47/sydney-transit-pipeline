# 🚆 Sydney Live Transit Streaming Pipeline (Apache Kafka + Apache Flink)

A real-time data engineering pipeline that ingests live GPS telemetry from **Transport for NSW (TfNSW) Open Data**, streams events through **Apache Kafka (KRaft mode)**, and computes rolling fleet metrics and congestion alerts using **Apache Flink SQL**.

---

## 🏗️ Architecture & Data Flow

```text
┌─────────────────────────┐      ┌──────────────────────────┐      ┌─────────────────────────┐
│  Transport for NSW API  │      │   Python GTFS Producer   │      │   Apache Kafka (KRaft)  │
│  (GTFS-Realtime .pb)    │─────▶│   (Decodes Protobuf ->   │─────▶│   Topic:                │
│  Polled every 15s       │      │    JSON + Enriches)      │      │   sydney-transit-pos    │
└─────────────────────────┘      └──────────────────────────┘      └────────────┬────────────┘
                                                                                │
┌─────────────────────────┐      ┌──────────────────────────┐                   │
│   Live Console / Sink   │      │   Apache Kafka Output    │                   ▼
│   (Monitoring & Alerts) │◀─────│   Topic:                 │◀─────┌─────────────────────────┐
│                         │      │   sydney-transit-metrics │      │    Apache Flink SQL     │
└─────────────────────────┘      └──────────────────────────┘      │  • Event-time Watermark │
                                                                   │  • 1-Min Tumbling Window│
                                                                   │  • Avg Speed & Fleet Ct │
                                                                   └─────────────────────────┘
```

### How It Works
1. **Ingestion (`producers/tfnsw_producer.py`):** Polls the TfNSW GTFS-Realtime v2 endpoint every 15 seconds, decodes the binary Protocol Buffer (`.pb`) payload, converts speeds from `m/s` to `km/h`, and publishes structured JSON messages to Kafka.
2. **Message Broker (`Apache Kafka`):** Runs in Zookeeper-free KRaft mode inside Docker, buffering live vehicle positions across 3 partitions keyed by `route_id`.
3. **Stream Processing (`Apache Flink SQL`):** Consumes `sydney-transit-positions`, handles out-of-order GPS timestamps with event-time watermarks, and calculates active train counts and average route speeds in 1-minute tumbling windows.

---

## 🛠️ Tech Stack

* **Data Source:** Transport for NSW (TfNSW) Open Data Hub (GTFS-Realtime v2 API)
* **Ingestion:** Python 3.10+, `requests`, `gtfs-realtime-bindings`, `protobuf`, `kafka-python-ng`, `python-dotenv`
* **Message Broker:** Apache Kafka 3.8.0 (KRaft Mode)
* **Stream Processing:** Apache Flink 1.20.0 (Flink SQL + Kafka SQL Connector 3.3.0)
* **Containerization:** Docker & Docker Compose

---

## 📁 Repository Structure

```text
sydney-transit-pipeline/
├── docker-compose.yml       # Kafka (KRaft), Flink JobManager & TaskManager
├── requirements.txt         # Pure-Python dependencies for the GTFS producer
├── .env.example             # Template for your TfNSW API token
├── .gitignore               # Ignores venv, .env, and __pycache__
├── producers/
│   └── tfnsw_producer.py    # Live GTFS-Realtime protobuf -> Kafka JSON producer
├── flink/
│   └── transit_metrics.sql  # Flink SQL DDL and tumbling window queries
└── README.md                # Complete project documentation and setup guide
```

---

## 🚀 Complete Setup & Run Guide

### Prerequisites
* **Docker Desktop** installed and running locally
* **Python 3.10+** installed
* A free **TfNSW Open Data API Token**

### Step 1: Get Your Free TfNSW API Token
1. Register or log in at the TfNSW Open Data Hub (`https://opendata.transport.nsw.gov.au/`).
2. Click your **Profile Icon** (top-right) -> **API Tokens**.
3. Enter a token name (e.g., `sydney-flink-pipeline`) and click **CREATE API TOKEN**.
4. Copy and save the generated token immediately (it will not be shown again).

### Step 2: Clone & Configure Environment Variables
```bash
git clone https://github.com/YOUR_USERNAME/sydney-transit-pipeline.git
cd sydney-transit-pipeline

# Copy the environment template
cp .env.example .env
```

Open `.env` and add your API key:
```env
TFNSW_API_KEY=your_actual_tfnsw_api_token_here
KAFKA_BROKER=localhost:9092
TOPIC_NAME=sydney-transit-positions
```

*(Ensure `.env` and `venv/` are listed in `.gitignore` so secrets are never pushed to GitHub.)*

### Step 3: Set Up Python Virtual Environment & Dependencies
```bash
python -m venv venv

# Activate virtual environment:
source venv/bin/activate        # macOS / Linux
source venv/Scripts/activate    # Windows (Git Bash)
# venv\Scripts\activate         # Windows (PowerShell / CMD)

# Install pure-Python packages (no C++ compiler required)
pip install -r requirements.txt
```

### Step 4: Start Apache Kafka & Apache Flink in Docker
```bash
docker compose up -d
```
* Verify all three containers (`kafka`, `flink-jobmanager`, `flink-taskmanager`) are running:
  ```bash
  docker ps
  ```
* Open the **Apache Flink Web UI** in your browser at: `http://localhost:8081`

### Step 5: Create Kafka Topics
> **Windows Git Bash Note:** Prefix `docker exec` commands with `MSYS_NO_PATHCONV=1` (or run `export MSYS_NO_PATHCONV=1` once per session) so Git Bash does not convert Linux container paths into Windows paths.

```bash
MSYS_NO_PATHCONV=1 docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --create \
  --topic sydney-transit-positions \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1

MSYS_NO_PATHCONV=1 docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --create \
  --topic sydney-transit-metrics \
  --bootstrap-server localhost:9092 \
  --partitions 3 \
  --replication-factor 1
```

Confirm topics were created:
```bash
MSYS_NO_PATHCONV=1 docker exec -it kafka /opt/kafka/bin/kafka-topics.sh \
  --list \
  --bootstrap-server localhost:9092
```

### Step 6: Run the Live Sydney Trains Producer
Start streaming real-time GPS vehicle positions from TfNSW into Kafka:
```bash
python producers/tfnsw_producer.py
```
Expected console output:
```text
Streaming TfNSW Sydney Trains -> Kafka...
[00:45:01] Published 142 live Sydney Trains events.
[00:45:16] Published 145 live Sydney Trains events.
```

### Step 7: Verify Live Events in Kafka
Open a second terminal window and inspect the incoming JSON messages:
```bash
MSYS_NO_PATHCONV=1 docker exec -it kafka /opt/kafka/bin/kafka-console-consumer.sh \
  --topic sydney-transit-positions \
  --bootstrap-server localhost:9092 \
  --max-messages 5
```

---

## 📊 Sample Data Schema

### Input Event (`sydney-transit-positions`)
```json
{
  "vehicle_id": "104.1422.104.128.A.8.81928374",
  "route_id": "T1_1a",
  "trip_id": "104A.1422.104.128.A.8.81928374",
  "latitude": -33.883142,
  "longitude": 151.206411,
  "speed_kmh": 54.36,
  "event_time": "2026-12-06 00:45:01"
}
```

### Supported TfNSW Endpoints
You can swap `TFNSW_URL` in `producers/tfnsw_producer.py` to ingest other Sydney transit modes:
* **Sydney Trains (v2):** `https://api.transport.nsw.gov.au/v2/gtfs/vehiclepos/sydneytrains`
* **Sydney Metro (v2):** `https://api.transport.nsw.gov.au/v2/gtfs/vehiclepos/metro`
* **Sydney Buses (v1):** `https://api.transport.nsw.gov.au/v1/gtfs/vehiclepos/buses`
* **Sydney Ferries (v1):** `https://api.transport.nsw.gov.au/v1/gtfs/vehiclepos/ferries/sydneyferries`
* **Train Trip Updates / Delays (v2):** `https://api.transport.nsw.gov.au/v2/gtfs/realtime/sydneytrains`

---

## 🧹 Troubleshooting & Cleanup

* **Git Bash `no such file or directory` on `docker exec`:** Always run `export MSYS_NO_PATHCONV=1` in Git Bash before executing Linux paths inside containers.
* **Stop all containers when finished:**
  ```bash
  docker compose down
  ```

---

## 🗺️ Project Roadmap

* [x] **Phase 1 — Infrastructure & Live Ingestion:** Dockerized Kafka (KRaft) + Flink 1.20 cluster and Python GTFS-Realtime v2 protobuf producer streaming live Sydney Trains telemetry.
* [ ] **Phase 2 — Flink SQL Stream Processing:** Define Kafka source/sink tables with event-time watermarks and compute 1-minute tumbling window aggregations (active fleet counts and average speed per line).
* [ ] **Phase 3 — Real-Time Delay Detection:** Ingest TfNSW `realtime/sydneytrains` Trip Updates and join with live vehicle positions to flag trains delayed by more than 5 minutes.
* [ ] **Phase 4 — Storage & Live Map Visualization:** Sink processed metrics into PostgreSQL/ClickHouse and build a real-time Grafana dashboard with live train positions and congestion alerts.

---

## 📄 License
This project is licensed under the MIT License. Live transit data is provided by Transport for NSW under the Creative Commons Attribution 4.0 International License.
