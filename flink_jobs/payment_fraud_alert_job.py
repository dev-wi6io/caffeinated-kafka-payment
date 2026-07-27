"""
Payment Fraud & Anomaly Detection Job (Additional Use-Case)
-----------------------------------------------------------
Demonstrates another stream-processing use-case for the same payment data:

  • Velocity Check: Detect merchants with an unusually high number of
    authorization attempts in a short window (possible carding attack).
  • Bank Anomaly Score: Flag issuer banks whose soft-decline ratio
    suddenly spikes (possible bank outage or fraud pattern).
  • Double‑Capture Detection: Alert when two CAPTURE events exist for
    the same payment_id (logical error / bug / fraud).

Run via Flink (see README for deployment instructions).
"""

import json
import time
from pyflink.datastream import StreamExecutionEnvironment, TimeCharacteristic
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaOffsetsInitializer,
)
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.common import Time
from pyflink.datastream.window import TumblingEventTimeWindows, SlidingEventTimeWindows
from pyflink.datastream.functions import (
    KeyedProcessFunction,
    ProcessFunction,
    RichMapFunction,
)
from pyflink.datastream.state import ValueStateDescriptor, MapStateDescriptor


# ──────────────────────────────────────────────
# 1. Deserialization
# ──────────────────────────────────────────────

class ParsePaymentEvent(RichMapFunction):
    """Parse raw JSON string into a Python dict."""

    def map(self, value: str):
        return json.loads(value)


# ──────────────────────────────────────────────
# 2. Velocity Check: excessive auth attempts
# ──────────────────────────────────────────────

class VelocityAlertFunction(KeyedProcessFunction):
    """
    Alert when a merchant exceeds N authorization attempts in a
    sliding time window (e.g. > 20 auths in 60 seconds).
    """

    def __init__(self, max_auths: int = 20, window_seconds: int = 60):
        self.max_auths = max_auths
        self.window_seconds = window_seconds

    def open(self, runtime_context):
        # State: list of timestamps for recent auth events
        dd = ValueStateDescriptor("auth_timestamps", Types.LIST(Types.STRING()))
        self.auth_state = runtime_context.get_state(dd)

    def process_element(self, value, ctx):
        event_type = value.get("event_type", "")
        if event_type != "authorization":
            return

        # Clean old timestamps outside the window
        now = time.time()
        timestamps = self.auth_state.value() or []
        timestamps = [ts for ts in timestamps if now - float(ts) <= self.window_seconds]

        # Add current timestamp
        timestamps.append(str(value.get("timestamp", now)))
        self.auth_state.update(timestamps)

        # Check threshold
        if len(timestamps) > self.max_auths:
            alert = {
                "alert_type": "velocity_check",
                "severity": "HIGH",
                "merchant_id": value.get("merchant_id", ""),
                "auth_count": len(timestamps),
                "window_seconds": self.window_seconds,
                "message": (
                    f"🚨 Merchant {value.get('merchant_id', '')} has {len(timestamps)} "
                    f"authorization attempts in {self.window_seconds}s — possible carding attack!"
                ),
                "timestamp": now,
            }
            yield json.dumps(alert)


# ──────────────────────────────────────────────
# 3. Bank Anomaly Score
# ──────────────────────────────────────────────

class BankAnomalyFunction(KeyedProcessFunction):
    """
    Track per-bank soft-decline ratio over a sliding window.
    If the ratio spikes above a threshold, yield an alert.
    """

    def __init__(self, alert_threshold: float = 0.6, window_size: int = 5):
        self.alert_threshold = alert_threshold
        self.window_size = window_size

    def open(self, runtime_context):
        desc = ValueStateDescriptor("decline_buffer", Types.LIST(Types.STRING()))
        self.buffer_state = runtime_context.get_state(desc)

    def process_element(self, value, ctx):
        if value.get("event_type") != "decline":
            return

        decline_code = value.get("decline_code", "")
        issuer_bank = value.get("issuer_bank", "")
        merchant_id = value.get("merchant_id", "")

        buf = self.buffer_state.value() or []
        is_soft = decline_code in ("12", "96")
        buf.append(json.dumps({"soft": is_soft, "ts": value.get("timestamp", time.time())}))

        # Keep only last N declines for the rolling ratio
        if len(buf) > self.window_size:
            buf = buf[-self.window_size:]

        self.buffer_state.update(buf)

        if len(buf) >= self.window_size:
            parsed = [json.loads(b) for b in buf]
            soft_count = sum(1 for p in parsed if p["soft"])
            ratio = soft_count / len(parsed)

            if ratio >= self.alert_threshold:
                alert = {
                    "alert_type": "bank_anomaly",
                    "severity": "MEDIUM",
                    "issuer_bank": issuer_bank,
                    "merchant_id": merchant_id,
                    "soft_decline_ratio": round(ratio, 2),
                    "window_size": self.window_size,
                    "message": (
                        f"⚠️ Bank {issuer_bank} (merchant: {merchant_id}) has "
                        f"{ratio:.0%} soft-decline rate — possible bank outage / fraud pattern."
                    ),
                    "timestamp": time.time(),
                }
                yield json.dumps(alert)


# ──────────────────────────────────────────────
# 4. Double-Capture Detection
# ──────────────────────────────────────────────

class DoubleCaptureFunction(KeyedProcessFunction):
    """
    Alert if a single payment_id receives more than one CAPTURE event.
    This is a logical error in the payment lifecycle.
    """

    def open(self, runtime_context):
        desc = ValueStateDescriptor("capture_count", Types.INT())
        self.capture_state = runtime_context.get_state(desc)

    def process_element(self, value, ctx):
        if value.get("event_type") != "capture":
            return

        count = self.capture_state.value() or 0
        count += 1
        self.capture_state.update(count)

        if count > 1:
            alert = {
                "alert_type": "double_capture",
                "severity": "CRITICAL",
                "payment_id": value.get("payment_id", ""),
                "merchant_id": value.get("merchant_id", ""),
                "amount": value.get("amount", 0),
                "capture_count": count,
                "message": (
                    f"🔥 Payment {value.get('payment_id', '')[:8]}... has {count} "
                    f"CAPTURE events (merchant: {value.get('merchant_id', '')}) — "
                    f"possible double-charge or system bug!"
                ),
                "timestamp": time.time(),
            }
            yield json.dumps(alert)


# ──────────────────────────────────────────────
# 5. Job Entrypoint
# ──────────────────────────────────────────────

def fraud_alert_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # Add Flink Kafka connector dependency
    env.add_jars(
        "file:///opt/flink/lib/flink-connector-kafka-3.0.1-1.18.jar",
    )

    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:29092")
        .set_topics("payment-events")
        .set_group_id("flink-fraud-consumer-group")
        .set_starting_offsets_initializer(KafkaOffsetsInitializer.latest())
        .set_value_deserializer(SimpleStringSchema())
        .build()
    )

    raw_stream = env.from_source(
        kafka_source,
        watermark_strategy=None,
        source_name="Kafka Payment Source",
        type_info=Types.STRING(),
    )

    # Parse JSON
    parsed = raw_stream.map(ParsePaymentEvent(), type_info=Types.MAP(Types.STRING(), Types.STRING()))

    # ── Pipeline 1: Velocity Check (keyed by merchant_id) ──
    velocity_alerts = (
        parsed.filter(lambda e: e.get("event_type") == "authorization")
        .key_by(lambda e: e.get("merchant_id", ""))
        .process(VelocityAlertFunction(max_auths=5, window_seconds=60))
    )
    velocity_alerts.print()  # In production, sink to Kafka alert topic or PostgreSQL

    # ── Pipeline 2: Bank Anomaly (keyed by issuer_bank + merchant) ──
    bank_alerts = (
        parsed.filter(lambda e: e.get("event_type") == "decline")
        .key_by(lambda e: f"{e.get('issuer_bank', '')}|{e.get('merchant_id', '')}")
        .process(BankAnomalyFunction(alert_threshold=0.6, window_size=5))
    )
    bank_alerts.print()

    # ── Pipeline 3: Double-Capture Detection (keyed by payment_id) ──
    capture_alerts = (
        parsed.filter(lambda e: e.get("event_type") == "capture")
        .key_by(lambda e: e.get("payment_id", ""))
        .process(DoubleCaptureFunction())
    )
    capture_alerts.print()

    env.execute("Payment Fraud & Anomaly Detection")


if __name__ == "__main__":
    fraud_alert_job()