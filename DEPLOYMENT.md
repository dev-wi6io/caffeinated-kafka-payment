# Deployment Guide

This guide provides step-by-step instructions for deploying and running the Real-Time Payment Funnel Analytics System in both local development and production environments.

## Local Development Environment (Kafka + Flink)

### Prerequisites

- Docker (for running Kafka + Flink locally)
- Python 3.10+
- Apache Flink (included in Docker Compose)
- PostgreSQL (for storing processed results)
- Grafana (for dashboarding)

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

---

## Deploying Flink Stream Processing Jobs

### Job 1: Payment Funnel Analytics

The primary analytics job that processes the raw `payment-events` Kafka stream and computes:

| Feature | Description | State |
|---------|-------------|-------|
| **Authorization Rate** | Real‑time ratio of approved vs total auth attempts, per merchant **and** per bank | Per‑key `ValueState` (fault‑tolerant) |
| **Decline Categorization** | Splits declines into **Soft** (retryable: codes `12`, `96`) vs **Hard** (terminal: codes `51`, `05`) with per‑(merchant, bank) counters | Per‑key `ValueState` |
| **Windowed Aggregations** | Per‑merchant and per‑bank stats over 5‑minute tumbling windows (auth rate, decline ratio, capture rate, TPV, unique counterparties) | Flink window state |
| **Payment Funnel** | Tracks the Authorize → Capture → Reversal lifecycle per merchant with stage‑wise conversion rates | Per‑key `ValueState` |

### Job 2: Fraud & Anomaly Detection

An additional use‑case demonstrating how the same raw stream can power security analytics:

| Feature | Description | State |
|---------|-------------|-------|
| **Velocity Check** | Alerts when a merchant exceeds N auth attempts in a sliding window (carding attack detection) | Per‑key `ValueState` (timestamp list) |
| **Bank Anomaly Score** | Flags issuer banks whose soft‑decline ratio spikes above a threshold (possible bank outage) | Per‑key `ValueState` (rolling buffer) |
| **Double‑Capture Detection** | Alerts when a single `payment_id` receives >1 CAPTURE event (system bug / double‑charge) | Per‑key `ValueState` (counter) |

### Deployment Steps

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

---

## GCP Production Deployment

### Prerequisites

- Google Cloud Platform account
- GCP SDK installed and configured
- Python 3.10+
- Google Cloud Pub/Sub, Dataflow, and BigQuery APIs enabled
- Looker Studio access

### Deployment Steps

1. **Generate & Stream Data:** Run your Python script to publish payment events to Pub/Sub.
2. **Process & Store:** Use Dataflow to process and load data into BigQuery.
3. **Visualize:** Build dashboards in Looker Studio connected to BigQuery.

### GCP Configuration Considerations

- **Pub/Sub**: Configure topic partitioning strategy based on transaction volume
- **Dataflow**: Select appropriate worker type and enable autoscaling
- **BigQuery**: Create partitioned tables (by date) with clustering on merchant_id/bank_id
- **IAM**: Configure service accounts with least-privilege access to Pub/Sub, Dataflow, and BigQuery

---

## Alternative Use‑Cases for the Same Stream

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
