# Real-Time Change Data Capture (CDC) Pipeline for Banking Transactions

This project demonstrates an end-to-end, real-time data streaming and processing pipeline tailored for financial transaction data. It utilizes Change Data Capture (CDC) to stream database events (INSERT, UPDATE, DELETE) instantly from a legacy-like relational database into a modern event-streaming backbone, applies real-time anomaly detection, and sinks the processed data into an analytical database.

![Architecture Flow](https://upload.wikimedia.org/wikipedia/commons/thumb/0/01/Apache_Kafka_logo.svg/320px-Apache_Kafka_logo.svg.png) <!-- Replace with an actual architecture diagram if you have one -->

## 🚀 The Business Problem
Banks, FinTechs, and legacy institutions rely heavily on core relational databases (like PostgreSQL, Oracle) for OLTP transactions. However, building fast, modern analytics directly against these core databases impacts production performance drastically. **Change Data Capture (CDC)** solves this by reading the database's Write-Ahead Log (WAL), streaming events instantaneously with near-zero performance degradation on the primary transactional database.

## 🛠️ Architecture & Tech Stack

This pipeline showcases decoupling of OLTP and OLAP systems via Apache Kafka.

1. **PostgreSQL**: Simulates a banking database (OLTP) containing a `transactions` table.
2. **Debezium**: Connected via Kafka Connect. It reads logical replication slots from Postgres and streams row-level changes to Kafka.
3. **Apache Kafka & ZooKeeper**: The central, fault-tolerant event streaming backbone.
4. **Kafka Streams (Java)**: A custom stream processing microservice (`kafka-streams-fraud-detector`) that parses CDC events, routes malformed payloads to a Dead Letter Queue (DLQ), and applies rule-based logic to score transactions for fraud in real-time.
5. **ClickHouse**: A blazing-fast analytical columnar database (OLAP) equipped with the Kafka Engine to consume scored events and materialize them into queryable `MergeTree` tables for dashboards.
6. **Kafka UI**: Open-source visualizer to monitor topics, consumer groups, and cluster health.
7. **Python Data Generator**: Simulates continuous banking transactions using the `Faker` library.

## 📂 Repository Structure

```text
.
├── docker-compose.yml                 # Infrastructure orchestration
├── postgres/
│   └── init.sql                       # DB schema and WAL replication level config
├── clickhouse/
│   └── init.sql                       # Setup of Kafka engines and materialized views
├── connect/
│   ├── connector.json                 # Debezium Connector Configuration
│   └── register-connector.ps1         # Script to register connector to Debezium locally
├── kafka-streams-fraud-detector/      # Java Maven project for stream processing
│   ├── src/main/java/.../FraudDetectorApp.java
│   └── Dockerfile
└── data-generator/                    # Python mock data generator
    └── main.py
```

## 🏁 How to Run Locally

### 1. Start the Infrastructure
Make sure Docker Desktop is running. In the root directory, spin up all containers:
```bash
docker-compose up -d --build
```
*This starts Zookeeper, Kafka, Postgres, ClickHouse, Kafka Connect, Kafka UI, and the custom Kafka Streams App.*

### 2. Register Debezium Source Connector
Once Kafka Connect is healthy (accessible on port 8083), register the Debezium Postgres connector via the provided script or an API call:
```powershell
# Windows
.\connect\register-connector.ps1

# Or via cURL (Mac/Linux)
curl -i -X POST -H "Accept:application/json" -H "Content-Type:application/json" http://localhost:8083/connectors/ -d @connect/connector.json
```

### 3. Generate Synthetic Transactions
Run the Python data generator to simulate live banking transactions continuously:
```bash
cd data-generator
python -m venv .venv
# Activate venv (source .venv/bin/activate on Mac/Linux, .venv\Scripts\Activate.ps1 on Windows)
pip install -r requirements.txt
python main.py
```

### 4. Monitor & Analyze
*   **Kafka UI**: Go to `http://localhost:8080`. Explore the `postgres.public.transactions` topic to see the raw Debezium CDC payload (featuring `before`, `after`, and `op` states). Explore the `transactions-scored` topic for the processed outputs.
*   **ClickHouse**: Connect a SQL client (e.g., DBeaver) to `localhost:8123`. Run real-time analytical queries against the `transactions_scored` table to view the fraud scores populating instantly.

```sql
SELECT transaction_id, amount, is_fraud, fraud_score, scoring_reason 
FROM transactions_scored 
ORDER BY inserted_at DESC 
LIMIT 10;
```

## 💡 Key Takeaways
*   **Decoupling**: Successfully separated the operational database from the analytics layer.
*   **Fault Tolerance**: Kafka Connect tracks WAL offsets. If the pipeline stops, it resumes right where it left off, ensuring exactly-once delivery semantics.
*   **Data Quality**: Implemented a Dead Letter Queue (DLQ) in Kafka Streams to isolate malformed payloads, preventing poison-pill messages from crashing the pipeline.
