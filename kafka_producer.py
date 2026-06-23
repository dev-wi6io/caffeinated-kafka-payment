"""
Kafka Producer for Payment Events
----------------------------------
Streams realistic payment lifecycle events to a local Kafka topic.
Each lifecycle is a complete state machine (Authorization → Capture → ...)
"""

from kafka import KafkaProducer
import json
import time
import random
from data_generator import generate_payment_lifecycle, generate_batch

# ──────────────────────────────────────────────
# Configuration
# ──────────────────────────────────────────────

KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
TOPIC = "payment-events"

# How many events to send per batch
BATCH_SIZE = 5

# How long to wait between batches (seconds)
BATCH_INTERVAL = 2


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
        # Optional: add key_serializer if you want to partition by a specific field
        # key_serializer=lambda k: k.encode("utf-8"),
    )


def send_lifecycle(producer: KafkaProducer, lifecycle: list[dict]) -> None:
    """
    Send all events in a single payment lifecycle to Kafka.
    
    Each event in the lifecycle is sent as an individual message
    to the same topic, allowing consumers to reconstruct the full
    payment flow by grouping on payment_id.
    """
    for event in lifecycle:
        future = producer.send(TOPIC, value=event)
        # Block until the message is sent (for debugging)
        record_metadata = future.get(timeout=10)
        print(
            f"  ✅ Sent: {event['event_type']:15s} "
            f"| {event['merchant_id']:20s} "
            f"| ${event['amount']:>7.2f} "
            f"| Partition: {record_metadata.partition} "
            f"| Offset: {record_metadata.offset}"
        )


def send_batch(producer: KafkaProducer, num_lifecycles: int = BATCH_SIZE) -> None:
    """
    Generate and send multiple independent payment lifecycles.
    """
    print(f"\n📦 Sending batch of {num_lifecycles} payment lifecycles...\n")
    
    for i in range(num_lifecycles):
        lifecycle = generate_payment_lifecycle()
        lifecycle_dicts = [event.model_dump() for event in lifecycle]
        
        print(f"  ── Payment #{i+1} (ID: {lifecycle[0].payment_id[:8]}...) ──")
        send_lifecycle(producer, lifecycle_dicts)
        
        # Small delay between lifecycles for realistic timing
        time.sleep(random.uniform(0.1, 0.3))
    
    print(f"\n✅ Batch sent successfully!\n")


# ──────────────────────────────────────────────
# Continuous Streaming Mode
# ──────────────────────────────────────────────

def stream_continuously(producer: KafkaProducer) -> None:
    """
    Continuously generate and stream payment events to Kafka.
    
    This simulates a real-time payment processing pipeline.
    Press Ctrl+C to stop.
    """
    print("=" * 60)
    print("💳 Streaming Payment Events to Kafka")
    print(f"   Topic: {TOPIC}")
    print(f"   Broker: {KAFKA_BOOTSTRAP_SERVERS}")
    print("   Press Ctrl+C to stop")
    print("=" * 60)
    
    try:
        while True:
            send_batch(producer, BATCH_SIZE)
            time.sleep(BATCH_INTERVAL)
    except KeyboardInterrupt:
        print("\n\n🛑 Streaming stopped by user")
    finally:
        producer.close()
        print("🔒 Producer closed")


# ──────────────────────────────────────────────
# Main
# ──────────────────────────────────────────────

if __name__ == "__main__":
    producer = create_producer()
    
    # Send a single batch to test
    print("🚀 Starting Kafka producer...")
    send_batch(producer, 3)
    
    # Uncomment to stream continuously:
    # stream_continuously(producer)