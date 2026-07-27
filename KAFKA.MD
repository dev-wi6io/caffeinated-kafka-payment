# Kafka Quick Start Guide

This guide will help you get started with Kafka after setting up the Docker Compose environment.

## Prerequisites

- Docker and Docker Compose installed
- Python 3.12
- `kafka-python` package installed (`pip install kafka-python`)

## 1. Start Kafka

Run the following command in the directory where your `docker-compose.yml` file is located:

```bash
docker compose up -d
```

This will start both Zookeeper and Kafka in the background.

## 2. Verify Kafka is Running

Check the status of the containers:

```bash
docker compose ps
```

You should see both `zookeeper` and `kafka` containers running.

## 3. Create a Topic

Kafka organizes data into **topics**. Before you can send or receive messages, you need to create a topic.

```bash
# Create a topic named 'payment-events'
docker exec -it kafka kafka-topics --create --topic payment-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

**Parameters explained:**
- `--topic`: The name of your topic (e.g., `payment-events`)
- `--partitions`: How many partitions (splits) the topic has. More partitions = more parallelism
- `--replication-factor`: How many copies of the data to keep. For local dev, `1` is fine
- `--bootstrap-server`: The address of your Kafka broker

### List all topics

```bash
docker exec -it kafka kafka-topics --list --bootstrap-server localhost:9092
```

### Describe a topic

```bash
docker exec -it kafka kafka-topics --describe --topic payment-events --bootstrap-server localhost:9092
```

## 4. Kafka Core Concepts

### Topics
A topic is a category or feed name to which messages are published. Think of it like a database table or a message queue.

### Partitions
Each topic is split into partitions. Messages within a partition are ordered and assigned an **offset** (a sequential ID number).

### Producers
Applications that publish (write) messages to Kafka topics.

### Consumers
Applications that subscribe to (read) messages from Kafka topics.

### Consumer Groups
A group of consumers that work together to consume a topic. Each partition is consumed by exactly one consumer in the group.

### Offsets
A unique identifier for each message within a partition. Consumers track their position using offsets.

### Brokers
The Kafka servers that form the cluster. Each broker handles data storage and message passing.

## 5. Kafka UI Tools

If you prefer a visual interface over the command line, here are some popular Kafka UI tools you can use:

### Option A: Kafdrop (Lightweight, Web-based)

Kafdrop is a simple web UI for viewing Kafka topics, browsing messages, and monitoring consumer groups.

Add this to your `docker-compose.yml`:

```yaml
  kafdrop:
    image: obsidiandynamics/kafdrop
    container_name: kafdrop
    ports:
      - "9000:9000"
    environment:
      KAFKA_BROKERCONNECT: kafka:29092
    depends_on:
      - kafka
```

Then restart and access at **http://localhost:9000**.

### Option B: Kafka UI (by Provectus) - Feature-rich

A more comprehensive UI with topic management, message browsing, and consumer group monitoring.

Add this to your `docker-compose.yml`:

```yaml
  kafka-ui:
    image: provectuslabs/kafka-ui
    container_name: kafka-ui
    ports:
      - "8080:8080"
    environment:
      KAFKA_CLUSTERS_0_NAME: local
      KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS: kafka:29092
    depends_on:
      - kafka
```

Then restart and access at **http://localhost:8080**.

### Option C: Conduktor (Desktop App)

Conduktor is a desktop application (macOS, Windows, Linux) with a polished UI for managing Kafka. It's great for production use.

- Download from: https://conduktor.io/download
- Free tier available for basic usage

### What you can do with these UIs:

- ✅ **Create/delete topics** with a click
- ✅ **View messages** in real-time (no need for console consumer)
- ✅ **Monitor consumer groups** and their lag
- ✅ **Produce test messages** directly from the UI
- ✅ **See partition details** and broker health
- ✅ **Inspect message schemas** (Avro, JSON, etc.)

## 6. Produce Messages (Send Data)

You can produce messages using the command line or a Python script.

### Using the Kafka Console Producer

```bash
# Send a simple message
echo "Hello, Kafka!" | docker exec -i kafka kafka-console-producer --topic payment-events --bootstrap-server localhost:9092

# Send multiple messages (type each line, press Ctrl+D to exit)
docker exec -i kafka kafka-console-producer --topic payment-events --bootstrap-server localhost:9092
```

### Using Python

```python
from kafka import KafkaProducer
import json

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

# Send a message
producer.send('payment-events', {'event_type': 'authorization', 'amount': 100.50})
producer.flush()
```

## 6. Consume Messages (Read Data)

### Using the Kafka Console Consumer

```bash
# Read messages from the beginning
docker exec -it kafka kafka-console-consumer --topic payment-events --bootstrap-server localhost:9092 --from-beginning

# Read only new messages (like tail -f)
docker exec -it kafka kafka-console-consumer --topic payment-events --bootstrap-server localhost:9092
```

### Using Python

```python
from kafka import KafkaConsumer
import json

consumer = KafkaConsumer(
    'payment-events',
    bootstrap_servers='localhost:9092',
    auto_offset_reset='earliest',
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)

for message in consumer:
    print(f"Partition: {message.partition}, Offset: {message.offset}, Value: {message.value}")
```

## 7. Run Your Data Generator

Now that Kafka is running, you can use your `data_generator.py` script to produce events:

```python
from kafka import KafkaProducer
import json
import time
from data_generator import generate_payment_event

producer = KafkaProducer(
    bootstrap_servers='localhost:9092',
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

while True:
    event = generate_payment_event()
    producer.send('payment-events', event.model_dump())
    print(f"Sent: {event.event_type} - {event.amount} {event.currency}")
    time.sleep(1)  # Send 1 event per second
```

## 8. Useful Kafka Commands

| Command | Description |
|---------|-------------|
| `docker compose ps` | Check container status |
| `docker compose logs kafka` | View Kafka logs |
| `docker compose logs zookeeper` | View Zookeeper logs |
| `docker compose down` | Stop all containers |
| `docker compose restart kafka` | Restart Kafka |

## 9. Troubleshooting

### "Connection refused" when connecting
Make sure Kafka is running:
```bash
docker compose ps
```

### "Topic not found"
Topics can be auto-created, but it's better to create them explicitly:
```bash
docker exec -it kafka kafka-topics --create --topic payment-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### "Broker not available"
Wait a few seconds after starting for Kafka to fully initialize, then check the logs:
```bash
docker compose logs kafka | tail -20
```

## Next Steps

Now that you have Kafka running:
1. Run your `data_generator.py` to produce payment events
2. Use the console consumer to verify messages are flowing
3. Build a stream processor (Spark Streaming, Flink, or Kafka Streams) to process the payment events
4. Store the processed data in a database for dashboarding

---

## 🚀 Running Flink Streaming Jobs

Two Flink jobs are included in `flink_jobs/`:

### Job 1: Payment Funnel Analytics

Processes the raw `payment-events` stream and computes:
- **Authorization Rate** – real‑time per‑merchant and per‑bank approval ratios
- **Decline Categorization** – splits declines into Soft (retryable) vs Hard (terminal)
- **Windowed Aggregations** – 5‑minute tumbling window stats per merchant and bank
- **Payment Funnel** – Authorize → Capture → Reversal conversion tracking

### Job 2: Fraud & Anomaly Detection

Additional use‑case demonstrating security analytics:
- **Velocity Check** – alerts on excessive auth attempts (carding attack detection)
- **Bank Anomaly Score** – flags banks with sudden soft‑decline spikes
- **Double‑Capture Detection** – alerts on duplicate capture events

### Deploy Steps

```bash
# 1. Copy job script to Flink container
docker cp flink_jobs/payment_analytics_job.py flink-jobmanager:/opt/flink/

# 2. Submit the job
docker exec -it flink-jobmanager ./bin/flink run \
  -py /opt/flink/payment_analytics_job.py

# 3. Monitor at http://localhost:8081
```

For the fraud detection job:

```bash
docker cp flink_jobs/payment_fraud_alert_job.py flink-jobmanager:/opt/flink/
docker exec -it flink-jobmanager ./bin/flink run \
  -py /opt/flink/payment_fraud_alert_job.py
```

### View Results in PostgreSQL

```bash
docker exec -it postgresql psql -U user -d payment_analytics

-- Check latest analytics
SELECT merchant_id, auth_rate FROM merchant_auth_rates ORDER BY auth_rate;
SELECT * FROM anomaly_alerts ORDER BY detected_at DESC LIMIT 5;
```