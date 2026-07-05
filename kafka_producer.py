"""
Kafka Producer for Payment Events
----------------------------------
Streams realistic payment lifecycle events to a local Kafka topic.
Each lifecycle is a complete state machine (Authorization → Capture → ...)

Usage:
    # Default: continuous streaming (sends batches every 60 seconds)
    python kafka_producer.py

    # Send one batch and exit (for testing)
    python kafka_producer.py --once

    # Custom interval (e.g., 5 minutes = 300 seconds)
    python kafka_producer.py --interval 300

    # Custom batch size
    python kafka_producer.py --batch 10
"""

import argparse
from kafka import KafkaProducer
import json
import time
import random
from data_generator import generate_payment_lifecycle, generate_batch

# ──────────────────────────────────────────────
# Default Configuration
# ──────────────────────────────────────────────

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "payment-events"

# Default: how many lifecycles per batch
DEFAULT_BATCH_SIZE = 5

# Default: seconds between batches (60 = 1 minute, 300 = 5 minutes)
DEFAULT_INTERVAL = 300


# ──────────────────────────────────────────────
# Producer Setup
# ──────────────────────────────────────────────

def create_producer() -> KafkaProducer:
    """
    Create and return a Kafka producer instance.
    
    Uses JSON serialization for the event values.
    """
    return KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


def send_lifecycle(producer: KafkaProducer, lifecycle: list[dict]) -> None:
    """
    Send all events in a single payment lifecycle to Kafka.
    """
    for event in lifecycle:
        future = producer.send(TOPIC, value=event)
        record_metadata = future.get(timeout=10)
        print(
            f"  ✅ Sent: {event['event_type']:15s} "
            f"| {event['merchant_id']:20s} "
            f"| ${event['amount']:>7.2f} "
            f"| Partition: {record_metadata.partition} "
            f"| Offset: {record_metadata.offset}"
        )


def send_batch(producer: KafkaProducer, num_lifecycles: int) -> None:
    """
    Generate and send multiple independent payment lifecycles.
    """
    timestamp = time.strftime("%Y-%m-%d %H:%M:%S")
    print(f"\n[{timestamp}] 📦 Sending batch of {num_lifecycles} payment lifecycles...\n")
    
    for i in range(num_lifecycles):
        lifecycle = generate_payment_lifecycle()
        lifecycle_dicts = [event.model_dump() for event in lifecycle]
        
        print(f"  ── Payment #{i+1} (ID: {lifecycle[0].payment_id[:8]}...) ──")
        send_lifecycle(producer, lifecycle_dicts)
        time.sleep(random.uniform(0.1, 0.3))
    
    print(f"\n✅ Batch sent successfully!\n")


def stream_continuously(producer: KafkaProducer, batch_size: int, interval_sec: int) -> None:
    """
    Continuously generate and stream payment events to Kafka.
    Sends a batch every `interval_sec` seconds.
    Press Ctrl+C to stop.
    """
    interval_min = interval_sec / 60
    print("=" * 60)
    print("💳 Streaming Payment Events to Kafka")
    print(f"   Topic:     {TOPIC}")
    print(f"   Broker:    {KAFKA_BOOTSTRAP_SERVERS}")
    print(f"   Batch:     {batch_size} lifecycles every {interval_sec}s ({interval_min:.1f} min)")
    print("   Press Ctrl+C to stop")
    print("=" * 60)
    
    try:
        batch_count = 1
        while True:
            print(f"\n── Batch #{batch_count} ──")
            send_batch(producer, batch_size)
            print(f"⏳ Waiting {interval_sec}s until next batch...")
            batch_count += 1
            time.sleep(interval_sec)
    except KeyboardInterrupt:
        print("\n\n🛑 Streaming stopped by user")
    finally:
        producer.close()
        print("🔒 Producer closed")


# ──────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Stream payment events to Kafka")
    parser.add_argument("--once", action="store_true",
                        help="Send one batch and exit (don't stream continuously)")
    parser.add_argument("--interval", type=int, default=DEFAULT_INTERVAL,
                        help=f"Seconds between batches (default: {DEFAULT_INTERVAL})")
    parser.add_argument("--batch", type=int, default=DEFAULT_BATCH_SIZE,
                        help=f"Number of lifecycles per batch (default: {DEFAULT_BATCH_SIZE})")
    args = parser.parse_args()

    producer = create_producer()
    
    if args.once:
        # Send a single batch and exit (good for testing)
        print("🚀 Sending one batch and exiting...")
        send_batch(producer, args.batch)
        producer.close()
        print("✅ Done!")
    else:
        # Stream continuously
        stream_continuously(producer, args.batch, args.interval)