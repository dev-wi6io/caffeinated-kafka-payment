# Real-Time Payment Funnel Analytics System

## Overview

A real-time data pipeline architecture designed to track payment authorization funnels and provide operational visibility into transaction outcomes for digital wallet systems. The system processes payment events to calculate authorization rates, categorize decline types (Soft vs Hard), and generate actionable insights for payment operations teams.

## Business Context

Digital wallet platforms require real-time visibility into payment transaction patterns to:
- Monitor authorization success rates across merchants and banks
- Identify and categorize decline reasons (Soft Declines: transient errors like bank timeouts; Hard Declines: final states like insufficient funds)
- Enable proactive operational responses to payment processing anomalies
- Support data-driven optimization of payment routing and retry logic

## Architecture

The system is implemented using two deployment models: a cloud-native GCP architecture and a local development environment using Kafka and Flink.

### GCP Cloud-Native Architecture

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

**Components:**

- **Data Generation**: Python-based mock Google Pay application generating payment events (Authorization, Capture, Reversal, Decline with ISO 8583 codes)
- **Ingestion Layer**: Google Cloud Pub/Sub topic handling high-throughput event streaming with horizontal scaling
- **Stream Processing**: Cloud Dataflow (Apache Beam) jobs performing real-time aggregation and decline categorization
- **Storage**: BigQuery partitioned and clustered fact tables optimized for analytical queries on payment transaction data
- **Visualization**: Looker Studio dashboards displaying TPV, auth latency percentiles, and decline analysis by geography/bank

### Local Development Architecture (Kafka + Flink)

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

**Components:**

- **Data Generation**: Identical Python mock application producing payment lifecycle events
- **Ingestion Layer**: Local Kafka cluster (Docker Compose) with 3 partitions for parallel processing
- **Stream Processing**: Apache Flink with JobManager and TaskManager providing exactly-once semantics and stateful processing
- **Storage**: PostgreSQL database with JDBC sink connector for processed metrics
- **Visualization**: Grafana dashboards connected to PostgreSQL for real-time operational monitoring

---

## System Design Principles

The architecture implements several critical patterns for financial data processing:

### Idempotency & Deduplication
Payment systems generate multiple authorization attempts (`auth_id`) for a single purchase intent (`payment_id`) due to retries and fallback mechanisms. The system implements deduplication logic at the stream processing layer to prevent double-counting of Total Payment Volume (TPV) and other financial metrics. Deduplication keys are based on payment intent identifiers with windowed aggregation.

### State Machine Tracking
Payment transactions follow a state machine pattern (Authorized → Captured → Settled → Reversed/Chargedback). The data model supports evolving transaction states over time through:
- Event-time processing with watermarks for out-of-order events
- Stateful stream processing maintaining per-transaction state
- SCD (Slowly Changing Dimensions) patterns for transaction status updates

### Late-Arriving Data Handling
The system accommodates back-dated events such as chargebacks occurring days or weeks after the original transaction. Processing logic includes:
- Event-time windowing with configurable allowed lateness
- Updates to previously computed aggregates without data inconsistency
- Audit trail preservation for historical financial reporting

### Exactly-Once Processing Semantics
Financial data accuracy requires guaranteed exactly-once processing despite failures or restarts. The architecture achieves this through:
- Kafka's idempotent producer and transactional consumer patterns
- Flink's checkpointing and savepoint mechanisms
- Idempotent writes to downstream storage systems

## Deployment Architecture

### Local Development Environment

**Infrastructure Components:**
- **Container Orchestration**: Docker Compose managing Kafka, Flink (JobManager + TaskManager), PostgreSQL, and Grafana
- **Kafka Configuration**: 3-partition topic (`payment-events`) with single replication factor for local development
- **Flink Configuration**: JobManager with 1 TaskManager (1 task slot) for local processing
- **Database Schema**: PostgreSQL with pre-configured tables for payment metrics and fraud alerts

**Deployment Steps:**
1. Start infrastructure: `docker compose up -d`
2. Create Kafka topic with 3 partitions
3. Deploy Flink jobs via JobManager REST API or CLI
4. Configure Grafana data source to PostgreSQL

**Configuration Files:**
- `docker-compose.yml`: Service definitions and networking
- `flink_jobs/`: Python Flink jobs for analytics and fraud detection
- `sql/init_schema.sql`: Database schema initialization
- `requirements.txt`: Python dependencies for producer and jobs

### GCP Production Environment

**Cloud Services:**
- **Pub/Sub**: Topic and subscription for event ingestion
- **Dataflow**: Streaming job templates or custom Apache Beam pipelines
- **BigQuery**: Dataset with partitioned tables for payment transactions
- **Looker Studio**: Dashboard definitions connected to BigQuery

**Deployment Considerations:**
- Pub/Sub topic partitioning strategy based on transaction volume
- Dataflow worker type and autoscaling configuration
- BigQuery table partitioning by date and clustering by merchant/bank
- IAM roles for service accounts accessing GCP resources

## Technical Specifications

### Local Development Stack
- **Container Runtime**: Docker 20.10+ with Docker Compose v2
- **Message Broker**: Apache Kafka 3.0+ (confluentinc/cp-kafka:latest)
- **Stream Processor**: Apache Flink 1.18+ (flink:1.18-python) with Python API
- **Database**: PostgreSQL 15+ with JDBC driver for Flink connectivity
- **Visualization**: Grafana 10+ with PostgreSQL data source plugin
- **Runtime**: Python 3.10+ with dependencies in `requirements.txt`

### GCP Production Stack
- **Event Ingestion**: Google Cloud Pub/Sub with topic partitioning
- **Stream Processing**: Cloud Dataflow (Apache Beam 2.50+) with streaming engine
- **Analytics Warehouse**: BigQuery with partitioned tables (partitioning by ingestion time, clustering by merchant_id/bank_id)
- **Visualization**: Looker Studio with BigQuery connector
- **IAM**: Service accounts with least-privilege access to Pub/Sub, Dataflow, and BigQuery

### Data Schema

**Payment Event Schema (Kafka/PubSub message format):**
```json
{
  "payment_id": "UUID",
  "auth_id": "UUID",
  "event_type": "authorization|capture|reversal|decline",
  "merchant_id": "string",
  "merchant_name": "string",
  "bank_id": "string",
  "bank_name": "string",
  "amount": "decimal",
  "currency": "string",
  "country_code": "string",
  "decline_code": "string|null",
  "timestamp": "ISO8601"
}
```

**Database Tables (PostgreSQL/BigQuery):**
- `merchant_auth_rates`: Real-time authorization rates per merchant
- `merchant_window_stats`: Windowed aggregation results (5-minute tumbling windows)
- `anomaly_alerts`: Fraud and anomaly detection alerts
- `payment_transactions`: Raw payment event sink (optional, for debugging)

## References

- Apache Kafka Documentation: https://kafka.apache.org/documentation/
- Google Cloud Pub/Sub Documentation: https://cloud.google.com/pubsub/docs
- Apache Flink Documentation: https://nightlies.apache.org/flink/flink-docs-stable/
- Google Cloud Dataflow Documentation: https://cloud.google.com/dataflow/docs
- Exactly-Once Processing Patterns: https://www.confluent.io/blog/exactly-once-semantics-are-possible-heres-how-apache-kafka-does-it/
- ISO 8583 Payment Transaction Standards

---

## Stream Processing Layer

The system implements two Apache Flink jobs for real-time payment stream analytics:

### Payment Analytics Job (`flink_jobs/payment_analytics_job.py`)

**Processing Logic:**
- **Authorization Rate Computation**: Real-time ratio of approved vs total auth attempts, maintained per merchant and per bank using `ValueState`
- **Decline Classification**: Categorization engine splitting declines into Soft (retryable: codes `12`, `96`) vs Hard (terminal: codes `51`, `05`) with per-key counters
- **Windowed Aggregations**: 5-minute tumbling window statistics including auth rate, decline ratio, capture rate, TPV, and unique counterparty counts
- **Payment Funnel Tracking**: State machine implementation tracking Authorize → Capture → Reversal lifecycle with stage-wise conversion rate computation

**State Management:**
- Per-key `ValueState` for fault-tolerant merchant/bank metrics
- Flink window state for temporal aggregations
- Checkpointing enabled for failure recovery

### Fraud & Anomaly Detection Job (`flink_jobs/payment_fraud_alert_job.py`)

**Detection Patterns:**
- **Velocity Analysis**: Sliding window carding attack detection using timestamp list state
- **Bank Health Monitoring**: Anomaly scoring for issuer banks based on soft-decline ratio thresholds with rolling buffer state
- **Transaction Integrity**: Double-capture detection using per-payment_id counters

**Alert Output:**
- Structured alert events written to PostgreSQL for operational visibility
- Configurable thresholds for detection sensitivity

### Stream Processing Architecture

**Event Source:** Kafka topic `payment-events` with 3 partitions ensuring parallel processing

**State Backend:** Flink's RocksDB state backend for scalable state management

**Fault Tolerance:** Exactly-once semantics via Kafka consumer group management and Flink checkpointing

**Scalability:** Horizontal scaling through Kafka partition parallelism and Flink TaskManager slots