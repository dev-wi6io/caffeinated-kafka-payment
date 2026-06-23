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

### Option 2: Local Development (Kafka-Based)

```mermaid
flowchart LR
    subgraph Data_Generation["📱 Data Generation"]
        A["Python Script<br/>(Mock Google Pay App)"]
    end

    subgraph Ingestion["📥 Ingestion"]
        B["Local Kafka<br/>(Docker Compose)"]
    end

    subgraph Processing["⚙️ Processing"]
        C1["Apache Spark Streaming"]
        C2["Apache Flink"]
        C3["Kafka Streams"]
    end

    subgraph Storage["💾 Storage & Analytics"]
        D1["PostgreSQL"]
        D2["MongoDB"]
        D3["ClickHouse"]
    end

    subgraph Dashboard["📊 Dashboarding"]
        E1["Grafana"]
        E2["Metabase"]
        E3["Streamlit"]
    end

    A -->|"Produce payment events"| B
    B -->|"Consume & process"| C1
    B -->|"Consume & process"| C2
    B -->|"Consume & process"| C3
    C1 -->|"Store results"| D1
    C1 -->|"Store results"| D2
    C1 -->|"Store results"| D3
    C2 -->|"Store results"| D1
    C2 -->|"Store results"| D2
    C2 -->|"Store results"| D3
    C3 -->|"Store results"| D1
    C3 -->|"Store results"| D2
    C3 -->|"Store results"| D3
    D1 -->|"Visualize"| E1
    D1 -->|"Visualize"| E2
    D1 -->|"Visualize"| E3
    D2 -->|"Visualize"| E1
    D2 -->|"Visualize"| E2
    D2 -->|"Visualize"| E3
    D3 -->|"Visualize"| E1
    D3 -->|"Visualize"| E2
    D3 -->|"Visualize"| E3
```

**Data Generation (The Mock Google Pay App):** Write a Python script that generates mock payment events (Authorization requests, Captures, Reversals, and Declines with codes like 51 or 05) and streams them.

**Ingestion (Local Kafka):**
Stream these events into a local Kafka topic. This setup is perfect for development, testing, and learning without incurring cloud costs. Kafka mimics Google Pay's gateway handling millions of concurrent split-second transactions.

**Processing (Apache Spark Streaming / Apache Flink / Kafka Streams):**
Process the stream using your preferred local streaming engine:
- **Apache Spark Streaming:** Great for batch-and-stream unified processing
- **Apache Flink:** True streaming with low latency
- **Kafka Streams:** Lightweight, Kafka-native processing

You will write code to:
- Calculate real-time Authorization Rates (approvals / total attempts).
- Categorize declines into 'Soft' and 'Hard' types for analysis and anomaly detection.

**Storage & Analytics (Local PostgreSQL / MongoDB / ClickHouse):**
Store the cleaned data in a local database. Structure it using partitioned tables to optimize for heavy query loads.
- **PostgreSQL:** Reliable, full-featured SQL database
- **MongoDB:** Flexible document store for JSON-like data
- **ClickHouse:** High-performance columnar database for analytics

**Dashboarding (Grafana / Metabase / Streamlit):**
Build a real-time operational dashboard monitoring TPV (Total Payment Volume), Auth Latency (P50/P99), and your Top Decline Reasons by Country/Issuer Bank.
- **Grafana:** Powerful, customizable dashboards with real-time capabilities
- **Metabase:** User-friendly BI tool with simple setup
- **Streamlit:** Python-native dashboards for quick prototyping

---

## 🧠 Core Financial Data Engineering Concepts You Will Master

By building this specific use case, you will solve the exact problems payments data engineers face daily:

**Idempotency & Deduplication:** Payment systems often generate multiple authorization attempts (`auth_id`) for a single purchase intent (`payment_id`), especially with retries. You will learn how to deduplicate these events in your streaming engine or database so you don't accidentally double-count Total Payment Volume (TPV) and other metrics.

**State Machine Tracking:** A payment isn't a static row; it's a state machine (Authorized → Captured → Settled). You will practice modeling data that updates over time.

**Handling Late-Arriving Data:** What happens when a user disputes a charge via a Chargeback 30 days after the purchase? You'll learn how to build pipelines that handle back-dated data updates without breaking historical financial reports.

**Exactly-Once Processing:** Ensure that each payment event is processed exactly once, even in the event of failures or restarts. This is critical for financial data accuracy.

## 🚀 How to Start Small

Don't worry about building it all at once. Start by writing the mock transaction generator in Python.

### For Local Kafka Setup:
1. **Install Kafka:** Use Docker for a quick setup:
   ```bash
   docker run -d --name kafka -p 9092:9092 apache/kafka:latest
   ```
2. **Create a Topic:**
   ```bash
   docker exec kafka kafka-topics --create --topic payment-events --bootstrap-server localhost:9092
   ```
3. **Generate & Stream Data:** Run your Python script to produce payment events to Kafka.
4. **Process & Store:** Use Spark Streaming or Kafka Streams to process and store data locally.
5. **Visualize:** Connect Grafana or Streamlit to your local database for real-time dashboards.

### For GCP Setup:
1. **Generate & Stream Data:** Run your Python script to publish payment events to Pub/Sub.
2. **Process & Store:** Use Dataflow to process and load data into BigQuery.
3. **Visualize:** Build dashboards in Looker Studio connected to BigQuery.

### Minimal Viable Pipeline:
Start by writing the mock transaction generator in Python, land the data as raw JSON files into local storage or GCS, load it into your database, and write SQL queries to calculate the metrics. Gradually add streaming and real-time components as you progress.

## 📋 Prerequisites

### For Local Kafka Setup:
- Docker (for running Kafka locally)
- Python 3.12
- Kafka Python client: `pip install kafka-python`
- Streaming engine of choice (Spark, Flink, or Kafka Streams)
- Database of choice (PostgreSQL, MongoDB, or ClickHouse)
- Dashboard tool (Grafana, Metabase, or Streamlit)

### For GCP Setup:
- Google Cloud Platform account
- GCP SDK installed and configured
- Python 3.12
- Google Cloud Pub/Sub, Dataflow, and BigQuery APIs enabled
- Looker Studio access

## 🎯 Learning Outcomes

By completing this project, you will gain hands-on experience with:
- Real-time stream processing architectures
- Message queue systems (Kafka or Pub/Sub)
- Stream processing frameworks (Spark Streaming, Flink, Kafka Streams, or Dataflow)
- Time-series data modeling and partitioning strategies
- Financial data deduplication and idempotency patterns
- Building real-time operational dashboards
- Handling late-arriving and out-of-order data
- Exactly-once processing semantics in streaming pipelines

## 📚 Additional Resources

- [Apache Kafka Documentation](https://kafka.apache.org/documentation/)
- [Google Cloud Pub/Sub Documentation](https://cloud.google.com/pubsub/docs)
- [Apache Spark Streaming Guide](https://spark.apache.org/docs/latest/streaming-programming-guide.html)
- [Google Cloud Dataflow Documentation](https://cloud.google.com/dataflow/docs)
- [Exactly-Once Processing Patterns](https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/)