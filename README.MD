# The Project: Real-Time Payment Funnel Analytics

## The Problem it Solves

In digital wallets like Google Pay, understanding payment failures and success patterns is critical for operational efficiency. If a transaction fails due to a "Soft Decline" (like a temporary bank timeout or a transient technical error), it might be worth investigating for potential optimization. Conversely, a "Hard Decline" (like insufficient funds) is typically a final state. A robust data pipeline is needed to provide real-time visibility into these transaction outcomes.

Your goal is to build an end-to-end data pipeline that tracks the payment authorization funnel in real-time and identifies transaction trends and key metrics for operational insights.

## 🛠️ Architecture Options

You can build this pipeline using either **Google Cloud Platform (GCP)** or **Local Development** setup:

### Option 1: GCP Architecture (Cloud-Native)

```mermaid
flowchart LR
    subgraph Data_Generation["📱 Data Generation"]
        A["Python Script<br/>(Mock Google Pay App)"]
    end

    subgraph Ingestion["📥 Ingestion"]
        B["Google Cloud Pub/Sub"]
    end

    subgraph Processing["⚙️ Processing"]
        C["Google Cloud Dataflow<br/>(Apache Beam)"]
    end

    subgraph Storage["💾 Storage & Analytics"]
        D["Google BigQuery<br/>(Partitioned & Clustered)"]
    end

    subgraph Dashboard["📊 Dashboarding"]
        E["Looker Studio"]
    end

    A -->|"Stream payment events"| B
    B -->|"Real-time processing"| C
    C -->|"Authorization rates<br/>Soft/Hard decline routing"| D
    D -->|"Query & visualize"| E
```

**Data Generation (The Mock Google Pay App):** Write a Python script that generates mock payment events (Authorization requests, Captures, Reversals, and Declines with codes like 51 or 05) and streams them.

**Ingestion (Google Cloud Pub/Sub):**
Stream these events into a Pub/Sub topic. This mimics Google Pay's gateway handling millions of concurrent split-second transactions.

**Processing (Google Cloud Dataflow / Apache Beam):**
Use Dataflow to process the stream. This is where your core data engineering logic lives. You will write code to:
- Calculate real-time Authorization Rates (approvals / total attempts).
- Categorize declines into 'Soft' and 'Hard' types for analysis and anomaly detection.

**Storage & Analytics (Google BigQuery):**
Stream the cleaned data into BigQuery. Structure it using a partitioned and clustered fact table (similar to the payment_transactions schema) to optimize for heavy query loads.

**Dashboarding (Looker Studio):**
Build a real-time operational dashboard monitoring TPV (Total Payment Volume), Auth Latency (P50/P99), and your Top Decline Reasons by Country/Issuer Bank.

---

### Option 2: Local Development (Kafka + Flink)

```mermaid
flowchart LR
    subgraph Data_Generation["📱 Data Generation"]
        A["Python Script<br/>(Mock Google Pay App)"]
    end

    subgraph Ingestion["📥 Ingestion"]
        B["Local Kafka<br/>(Docker Compose)"]
    end

    subgraph Processing["⚙️ Processing"]
        C["Apache Flink<br/>(JobManager + TaskManager)"]
    end

    subgraph Storage["💾 Storage & Analytics"]
        D["PostgreSQL"]
    end

    subgraph Dashboard["📊 Dashboarding"]
        E["Grafana"]
    end

    A -->|"Produce payment events"| B
    B -->|"Consume with Kafka Source"| C
    C -->|"Calculate auth rates,<br/>categorize declines"| D
    D -->|"Visualize"| E
```

**Data Generation (The Mock Google Pay App):** Write a Python script that generates mock payment events (Authorization requests, Captures, Reversals, and Declines with codes like 51 or 05) and streams them.

**Ingestion (Local Kafka):**
Stream these events into a local Kafka topic. This setup is perfect for development, testing, and learning without incurring cloud costs. Kafka mimics Google Pay's gateway handling millions of concurrent split-second transactions.

**Processing (Apache Flink):**
Use Flink to process the stream in real-time. Flink provides true streaming with low latency, exactly‑once semantics, and rich state management – ideal for payment funnel analytics. You will write a Flink job to:
- Calculate real‑time Authorization Rates (approvals / total attempts).
- Categorize declines into 'Soft' and 'Hard' types for analysis and anomaly detection.
- Maintain per‑merchant, per‑bank state for accurate aggregations.

**Storage & Analytics (PostgreSQL):**
Write the processed results into a local PostgreSQL database. Flink can sink data directly to a JDBC table, storing metrics such as:
- Authorization rate per merchant per minute.
- Soft decline count by bank.
- Total Payment Volume (TPV) per hour.

**Dashboarding (Grafana):**
Connect Grafana to PostgreSQL and build a real‑time operational dashboard monitoring TPV, Auth Latency (P50/P99), and Top Decline Reasons by Merchant/Bank.

---

## 🧠 Core Financial Data Engineering Concepts You Will Master

By building this specific use case, you will solve the exact problems payments data engineers face daily:

**Idempotency & Deduplication:** Payment systems often generate multiple authorization attempts (`auth_id`) for a single purchase intent (`payment_id`), especially with retries. You will learn how to deduplicate these events in your streaming engine or database so you don't accidentally double-count Total Payment Volume (TPV) and other metrics.

**State Machine Tracking:** A payment isn't a static row; it's a state machine (Authorized → Captured → Settled). You will practice modeling data that updates over time.

**Handling Late-Arriving Data:** What happens when a user disputes a charge via a Chargeback 30 days after the purchase? You'll learn how to build pipelines that handle back-dated data updates without breaking historical financial reports.

**Exactly-Once Processing:** Ensure that each payment event is processed exactly once, even in the event of failures or restarts. This is critical for financial data accuracy.

## 🚀 How to Start Small

Don't worry about building it all at once. Start by writing the mock transaction generator in Python.

### Quickstart: Simulate Payment Events

#### 1. Start Kafka with Docker Compose

```bash
# From the project root (caffeinated-kafka-payment)
docker compose up -d
```

Verify Kafka is running:

```bash
docker compose ps
```

#### 2. Create the Kafka Topic

```bash
docker exec -it kafka kafka-topics --create --topic payment-events \
  --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

#### 3. Install Python Dependencies

```bash
pip install -r requirements.txt
```

#### 4. Run the Producer

Choose how you want to simulate events:

| Command | What it does |
|---------|-------------|
| `python kafka_producer.py --once` | Sends **one batch** (5 lifecycles) and exits — good for testing |
| `python kafka_producer.py` | Streams continuously — sends 5 lifecycles **every 60 seconds** |
| `python kafka_producer.py --interval 300` | Streams 5 lifecycles **every 5 minutes** |
| `python kafka_producer.py --batch 10 --interval 600` | Streams 10 lifecycles **every 10 minutes** |

Press **Ctrl+C** to stop the continuous stream.

#### 5. Verify Events in Kafka

Check the messages are flowing using Kafka UI at **http://localhost:8080**:

1. Go to Topics → `payment-events`
2. Click "Messages" to browse live events
3. You should see payment lifecycles appearing

Or verify via CLI:

```bash
docker exec -it kafka kafka-console-consumer \
  --topic payment-events --bootstrap-server localhost:9092 \
  --from-beginning --max-messages 5
```

#### 6. View the Data Generator Docs

For full details on the payment lifecycle state machine:

```
open DATA_GENERATOR.MD
```

### What Happens When You Run It

Each batch produces realistic payment lifecycles like this:

```
[2026-06-24 10:30:00] 📦 Sending batch of 5 payment lifecycles...

  ── Payment #1 (ID: a1b2c3d4...) ──
  ✅ Sent: authorization     | FairPrice Group       | $ 456.78 | Partition: 1 | Offset: 0
  ✅ Sent: capture            | FairPrice Group       | $ 456.78 | Partition: 1 | Offset: 1

  ── Payment #2 (ID: e5f6g7h8...) ──
  ✅ Sent: authorization     | Grab Holdings         | $ 123.45 | Partition: 2 | Offset: 2
  ✅ Sent: decline            | Grab Holdings         | $ 123.45 | Partition: 2 | Offset: 3

  ...

⏳ Waiting 60s until next batch...
```

### For Local Kafka + Flink Pipeline:
1. **Start Kafka + Flink:** `docker compose up -d` (uncomment the Flink services in `docker-compose.yml` first)
2. **Create Topic:** `docker exec -it kafka kafka-topics --create --topic payment-events --bootstrap-server localhost:9092 --partitions 3`
3. **Generate & Stream Data:** `python kafka_producer.py --interval 300` (every 5 min)
4. **Submit Flink Job:** `docker exec -it flink-jobmanager ./bin/flink run -py /path/to/flink_job.py`
5. **Visualize:** Open Grafana at `http://localhost:3000` and connect to PostgreSQL.

### For GCP Setup:
1. **Generate & Stream Data:** Run your Python script to publish payment events to Pub/Sub.
2. **Process & Store:** Use Dataflow to process and load data into BigQuery.
3. **Visualize:** Build dashboards in Looker Studio connected to BigQuery.

## 📋 Prerequisites

### For Local Kafka + Flink Setup:
- Docker (for running Kafka + Flink locally)
- Python 3.10+
- Install dependencies: `pip install -r requirements.txt`
- Apache Flink (included in Docker Compose)
- PostgreSQL (for storing processed results)
- Grafana (for dashboarding)

### For GCP Setup:
- Google Cloud Platform account
- GCP SDK installed and configured
- Python 3.10+
- Google Cloud Pub/Sub, Dataflow, and BigQuery APIs enabled
- Looker Studio access

## 🎯 Learning Outcomes

By completing this project, you will gain hands-on experience with:
- Real-time stream processing architectures
- Message queue systems (Kafka or Pub/Sub)
- Stream processing with Apache Flink (true streaming, exactly‑once semantics, state management)
- Time-series data modeling and partitioning strategies
- Financial data deduplication and idempotency patterns
- Building real-time operational dashboards with Grafana
- Handling late-arriving and out-of-order data
- Exactly-once processing semantics in streaming pipelines

## 📚 Additional Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Google Cloud Pub/Sub Documentation](https://cloud.google.com/pubsub/docs)
- [Apache Flink Documentation](https://nightlies.apache.org/flink/flink-docs-stable/)
- [Google Cloud Dataflow Documentation](https://cloud.google.com/dataflow/docs)
- [Exactly-Once Processing Patterns](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/)

---

## 🔥 Flink Streaming Analytics Jobs

Two Flink jobs are provided for real‑time payment stream processing:

### Job 1: Payment Funnel Analytics (`flink_jobs/payment_analytics_job.py`)

The primary analytics job that processes the raw `payment-events` Kafka stream and computes:

| Feature | Description | State |
|---------|-------------|-------|
| **Authorization Rate** | Real‑time ratio of approved vs total auth attempts, per merchant **and** per bank | Per‑key `ValueState` (fault‑tolerant) |
| **Decline Categorization** | Splits declines into **Soft** (retryable: codes `12`, `96`) vs **Hard** (terminal: codes `51`, `05`) with per‑(merchant, bank) counters | Per‑key `ValueState` |
| **Windowed Aggregations** | Per‑merchant and per‑bank stats over 5‑minute tumbling windows (auth rate, decline ratio, capture rate, TPV, unique counterparties) | Flink window state |
| **Payment Funnel** | Tracks the Authorize → Capture → Reversal lifecycle per merchant with stage‑wise conversion rates | Per‑key `ValueState` |

### Job 2: Fraud & Anomaly Detection (`flink_jobs/payment_fraud_alert_job.py`)

An additional use‑case demonstrating how the same raw stream can power security analytics:

| Feature | Description | State |
|---------|-------------|-------|
| **Velocity Check** | Alerts when a merchant exceeds N auth attempts in a sliding window (carding attack detection) | Per‑key `ValueState` (timestamp list) |
| **Bank Anomaly Score** | Flags issuer banks whose soft‑decline ratio spikes above a threshold (possible bank outage) | Per‑key `ValueState` (rolling buffer) |
| **Double‑Capture Detection** | Alerts when a single `payment_id` receives >1 CAPTURE event (system bug / double‑charge) | Per‑key `ValueState` (counter) |

### How to Deploy the Flink Jobs

#### 1. Start the Infrastructure

```bash
docker compose up -d
```

This starts Kafka, Flink (JobManager + TaskManager), PostgreSQL, and Grafana.

#### 2. Create the Kafka Topic

```bash
docker exec -it kafka kafka-topics --create --topic payment-events \
  --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

#### 3. Start Producing Payment Events

```bash
python kafka_producer.py --interval 300
```

#### 4. Submit the Analytics Job to Flink

```bash
# Copy the job script into the Flink container
docker cp flink_jobs/payment_analytics_job.py flink-jobmanager:/opt/flink/

# Submit the job
docker exec -it flink-jobmanager ./bin/flink run \
  -py /opt/flink/payment_analytics_job.py \
  -pyarch file:///opt/flink/lib/flink-connector-kafka-3.0.1-1.18.jar
```

Or for the fraud detection job:

```bash
docker cp flink_jobs/payment_fraud_alert_job.py flink-jobmanager:/opt/flink/
docker exec -it flink-jobmanager ./bin/flink run \
  -py /opt/flink/payment_fraud_alert_job.py
```

#### 5. Monitor the Job

Open the Flink Dashboard at **http://localhost:8081** to see:
- Running job graphs with operator metrics
- Backpressure, checkpoint sizes, and latency
- TaskManager logs for debugging

#### 6. View Analytics in PostgreSQL

```bash
docker exec -it postgresql psql -U user -d payment_analytics

-- Check merchant auth rates
SELECT * FROM merchant_auth_rates;

-- Check latest window stats
SELECT * FROM merchant_window_stats ORDER BY window_start DESC LIMIT 10;

-- Check anomaly alerts
SELECT * FROM anomaly_alerts ORDER BY detected_at DESC LIMIT 10;
```

#### 7. Visualize in Grafana

Open **http://localhost:3000** (admin / admin) and add a PostgreSQL data source:
- Host: `postgresql:5432`
- Database: `payment_analytics`
- User: `user`
- Password: `password`

Then build dashboards for:
- **Authorization Rate** over time (per merchant / per bank)
- **Decline Breakdown** (soft vs hard by merchant)
- **Payment Funnel** conversion rates
- **Anomaly Alerts** timeline

### Alternative Use‑Cases for the Same Stream

The raw `payment-events` Kafka stream can power many other analytics:

| Use‑Case | Description | Flink Approach |
|----------|-------------|----------------|
| **TPV Dashboard** | Real‑time Total Payment Volume by merchant, currency, country | Windowed `SUM(amount)` aggregations |
| **Latency Tracking** | Time between Authorization → Capture (payment processing speed) | `KeyedProcessFunction` with timer |
| **Retry Analysis** | Track soft‑decline → retry → success/failure rates | Stateful join on `payment_id` |
| **Cross‑Border Payments** | Flag transactions where country ≠ issuer bank country | `RichMapFunction` with enrichment |
| **Merchant Ranking** | Top merchants by volume, approval rate, or decline rate | Windowed sorting / `TopN` function |
| **Real‑time Alerts** | Slack / email alerts when auth rate drops below threshold | Side outputs + external sink |
| **Settlement Projections** | Predict daily settlement amounts based on current capture rate | Windowed `SUM` with projection |