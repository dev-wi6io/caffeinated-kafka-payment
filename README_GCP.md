# Real-Time Payment Funnel Analytics System - GCP Deployment Guide

## Overview

This document covers the cloud-native GCP deployment of the Real-Time Payment Funnel Analytics System. For local development using Kafka and Flink, see the main [README.md](README.md).

## GCP Cloud-Native Architecture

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

### Components

- **Data Generation**: Python-based mock Google Pay application generating payment events (Authorization, Capture, Reversal, Decline with ISO 8583 codes)
- **Ingestion Layer**: Google Cloud Pub/Sub topic handling high-throughput event streaming with horizontal scaling
- **Stream Processing**: Cloud Dataflow (Apache Beam) jobs performing real-time aggregation and decline categorization
- **Storage**: BigQuery partitioned and clustered fact tables optimized for analytical queries on payment transaction data
- **Visualization**: Looker Studio dashboards displaying TPV, auth latency percentiles, and decline analysis by geography/bank

## GCP Production Environment

### Cloud Services

- **Pub/Sub**: Topic and subscription for event ingestion
- **Dataflow**: Streaming job templates or custom Apache Beam pipelines
- **BigQuery**: Dataset with partitioned tables for payment transactions
- **Looker Studio**: Dashboard definitions connected to BigQuery

### Deployment Considerations

- **Pub/Sub Topic Partitioning**: Strategy based on transaction volume (typically by merchant_id or geographic region)
- **Dataflow Worker Configuration**: 
  - Worker type: n1-standard-4 or n1-standard-8 for streaming jobs
  - Autoscaling: 2-10 workers based on input rate
  - Max workers: Configure based on expected peak load
- **BigQuery Table Design**:
  - Partitioning: By date (ingestion_timestamp or event_date)
  - Clustering: By merchant_id, bank_id, country_code for query optimization
  - Retention: Configure based on regulatory requirements
- **IAM Roles**: Service accounts with least-privilege access to Pub/Sub, Dataflow, and BigQuery

### Technical Stack

- **Event Ingestion**: Google Cloud Pub/Sub with topic partitioning
- **Stream Processing**: Cloud Dataflow (Apache Beam 2.50+) with streaming engine
- **Analytics Warehouse**: BigQuery with partitioned tables (partitioning by ingestion time, clustering by merchant_id/bank_id)
- **Visualization**: Looker Studio with BigQuery connector
- **IAM**: Service accounts with least-privilege access to Pub/Sub, Dataflow, and BigQuery

### Data Schema (GCP)

**Payment Event Schema (Pub/Sub message format):**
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

**BigQuery Tables:**
- `payment_analytics.merchant_auth_rates`: Real-time authorization rates per merchant
- `payment_analytics.merchant_window_stats`: Windowed aggregation results (5-minute tumbling windows)
- `payment_analytics.anomaly_alerts`: Fraud and anomaly detection alerts
- `payment_analytics.payment_transactions`: Raw payment event sink (optional, for debugging)

## Deployment Steps

### Prerequisites

- GCP Project with billing enabled
- gcloud CLI installed and authenticated
- Appropriate IAM permissions (Pub/Sub Admin, Dataflow Admin, BigQuery Admin)

### Step 1: Set Up GCP Resources

```bash
export PROJECT_ID="your-gcp-project"
export REGION="us-central1"
export DATASET_ID="payment_analytics"

# Create BigQuery dataset
bq mk --dataset \
  --location=$REGION \
  $PROJECT_ID:$DATASET_ID

# Create Pub/Sub topic
gcloud pubsub topics create payment-events \
  --project=$PROJECT_ID \
  --message-retention-duration=24h
```

### Step 2: Create BigQuery Tables

```sql
-- Create merchant auth rates table
CREATE TABLE `project.payment_analytics.merchant_auth_rates` (
  merchant_id STRING,
  merchant_name STRING,
  auth_rate FLOAT64,
  total_attempts INT64,
  successful_auths INT64,
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  processed_timestamp TIMESTAMP
)
PARTITION BY DATE(processed_timestamp)
CLUSTER BY merchant_id;

-- Create windowed stats table
CREATE TABLE `project.payment_analytics.merchant_window_stats` (
  merchant_id STRING,
  bank_id STRING,
  window_start TIMESTAMP,
  window_end TIMESTAMP,
  auth_rate FLOAT64,
  decline_ratio FLOAT64,
  soft_decline_count INT64,
  hard_decline_count INT64,
  total_volume FLOAT64,
  processed_timestamp TIMESTAMP
)
PARTITION BY DATE(processed_timestamp)
CLUSTER BY merchant_id, bank_id;

-- Create anomaly alerts table
CREATE TABLE `project.payment_analytics.anomaly_alerts` (
  alert_id STRING,
  alert_type STRING,
  merchant_id STRING,
  bank_id STRING,
  severity STRING,
  message STRING,
  alert_timestamp TIMESTAMP,
  processed_timestamp TIMESTAMP
)
PARTITION BY DATE(processed_timestamp)
CLUSTER BY merchant_id, alert_type;
```

### Step 3: Deploy Dataflow Job

```bash
# Set up Python environment
python3 -m venv venv
source venv/bin/activate
pip install apache-beam[gcp]

# Deploy streaming job
python payment_analytics_beam_job.py \
  --project=$PROJECT_ID \
  --region=$REGION \
  --runner=DataflowRunner \
  --temp_location=gs://your-bucket/temp \
  --staging_location=gs://your-bucket/staging \
  --input_topic=projects/$PROJECT_ID/topics/payment-events \
  --output_table=$PROJECT_ID:$DATASET_ID.merchant_auth_rates
```

### Step 4: Configure Looker Studio

1. Create new Looker Studio report
2. Connect to BigQuery dataset `payment_analytics`
3. Create visualizations:
   - Authorization rates by merchant (time series)
   - Decline breakdown (soft vs hard)
   - Transaction volume by geography
   - Bank health metrics

## Monitoring & Operations

### Key Metrics to Monitor

- **Pub/Sub**: Message lag, publish rate, oldest unacked message age
- **Dataflow**: Worker CPU/memory utilization, autoscaling events, processing latency
- **BigQuery**: Query performance, slot utilization, table size growth

### Setting Up Alerts

```bash
# Example: Alert on high Pub/Sub message lag
gcloud alpha monitoring policies create \
  --notification-channels=<CHANNEL_ID> \
  --display-name="Pub/Sub Payment Events Lag" \
  --condition-display-name="Message lag > 60s" \
  --condition-threshold-value=60 \
  --condition-threshold-duration=300s
```

## Cost Optimization

- **Pub/Sub**: Monitor subscription lag; remove unused subscriptions
- **Dataflow**: Use Flex Slots for committed capacity; enable autoscaling
- **BigQuery**: Partition and cluster tables; use BI Engine for cached queries
- **Storage**: Implement table expiration policies; archive old data to Cloud Storage

## References

- [Google Cloud Pub/Sub Documentation](https://cloud.google.com/pubsub/docs)
- [Google Cloud Dataflow Documentation](https://cloud.google.com/dataflow/docs)
- [BigQuery Documentation](https://cloud.google.com/bigquery/docs)
- [Looker Studio Documentation](https://support.google.com/looker-studio)
- [Apache Beam Documentation](https://beam.apache.org/documentation/)
