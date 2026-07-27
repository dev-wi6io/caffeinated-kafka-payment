"""
Payment Funnel Analytics Job (Enhanced)
========================================
Real‑time payment funnel analytics with Apache Flink's DataStream API.

What this job does:
  1. **Authorization Rate** – real‑time ratio of approved vs total authorization
     attempts, maintained as per‑merchant and per‑bank state.
  2. **Decline Categorization** – splits declines into **Soft** (retryable) vs
     **Hard** (terminal) types, with per‑(merchant, bank) counters.
  3. **Windowed Aggregations** – per‑merchant and per‑issuer‑bank statistics
     computed over tumbling windows (5 min) using Flink's managed state.
  4. **Payment Funnel** – tracks the Authorization → Capture → Reversal
     conversion funnel per merchant with stage‑wise rates.

Output sinks: print to stdout (default), can be extended to Kafka / JDBC.

Run via Flink (see README for deployment instructions).
"""

import json
import time
from datetime import datetime, timezone
from typing import Optional

from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaSource,
    KafkaOffsetsInitializer,
)
from pyflink.common.serialization import SimpleStringSchema
from pyflink.common.typeinfo import Types
from pyflink.common import Time
from pyflink.datastream.window import TumblingProcessingTimeWindows
from pyflink.datastream.functions import (
    KeyedProcessFunction,
    AggregateFunction,
    RichMapFunction,
)
from pyflink.datastream.state import ValueStateDescriptor


# ══════════════════════════════════════════════
# 0.  Decline Code Lookup
# ══════════════════════════════════════════════

SOFT_DECLINE_CODES = {"12", "96"}   # 12 = soft decline, 96 = system error
HARD_DECLINE_CODES = {"51", "05"}   # 51 = insufficient funds, 05 = do not honour


def categorize_decline(decline_code: Optional[str]) -> str:
    """Return 'soft', 'hard', or 'unknown' based on the decline reason code."""
    if decline_code in SOFT_DECLINE_CODES:
        return "soft"
    if decline_code in HARD_DECLINE_CODES:
        return "hard"
    return "unknown"


# ══════════════════════════════════════════════
# 1.  Deserialisation
# ══════════════════════════════════════════════

class ParsePaymentEvent(RichMapFunction):
    """Parse a raw JSON Kafka message into a Python dict."""

    def map(self, value: str) -> dict:
        return json.loads(value)


# ══════════════════════════════════════════════
# 2.  Authorization Rate (per‑merchant / per‑bank)
# ══════════════════════════════════════════════
#
# Keyed state: total_attempts (LONG), successful_auths (LONG)
# Emits a running auth_rate on every new authorization event.
# ══════════════════════════════════════════════

class AuthorizationRateFunction(KeyedProcessFunction):
    """
    Stateful per‑key (merchant or bank) authorisation rate.

        auth_rate = successful_authorisations / total_authorisation_attempts
    """

    def open(self, runtime_context):
        self.total_attempts = runtime_context.get_state(
            ValueStateDescriptor("total_attempts", Types.LONG())
        )
        self.successful_auths = runtime_context.get_state(
            ValueStateDescriptor("successful_auths", Types.LONG())
        )

    def process_element(self, value: dict, ctx):
        event_type = value.get("event_type", "")
        status = value.get("status", "")
        key = value.get("merchant_id") or value.get("issuer_bank", "unknown")

        if event_type != "authorization":
            return

        total = self.total_attempts.value() or 0
        success = self.successful_auths.value() or 0

        total += 1
        if status == "success":
            success += 1

        self.total_attempts.update(total)
        self.successful_auths.update(success)

        rate = success / total if total > 0 else 0.0

        result = {
            "metric": "authorization_rate",
            "entity": value.get("merchant_id") and "merchant_id" or "issuer_bank",
            "entity_value": key,
            "total_attempts": total,
            "successful_auths": success,
            "auth_rate": round(rate, 4),
            "timestamp": value.get("timestamp", time.time()),
        }
        yield json.dumps(result)


# ══════════════════════════════════════════════
# 3.  Decline Categorisation (Soft / Hard)
# ══════════════════════════════════════════════
#
# Keyed by (merchant_id, issuer_bank) – keeps soft / hard counters in state.
# ══════════════════════════════════════════════

class DeclineCategorizationFunction(KeyedProcessFunction):
    """
    Categorise each decline event and maintain per‑(merchant, bank) counters.
    Emits an enriched JSON record with the decline category and aggregates.
    """

    def open(self, runtime_context):
        self.soft_count = runtime_context.get_state(
            ValueStateDescriptor("soft_decline_count", Types.LONG())
        )
        self.hard_count = runtime_context.get_state(
            ValueStateDescriptor("hard_decline_count", Types.LONG())
        )
        self.total_declines = runtime_context.get_state(
            ValueStateDescriptor("total_declines", Types.LONG())
        )

    def process_element(self, value: dict, ctx):
        if value.get("event_type") != "decline":
            return

        category = categorize_decline(value.get("decline_code"))

        soft = self.soft_count.value() or 0
        hard = self.hard_count.value() or 0
        total = self.total_declines.value() or 0

        total += 1
        if category == "soft":
            soft += 1
        elif category == "hard":
            hard += 1

        self.soft_count.update(soft)
        self.hard_count.update(hard)
        self.total_declines.update(total)

        enriched = {
            **value,
            "decline_category": category,
            "aggregates": {
                "soft_declines": soft,
                "hard_declines": hard,
                "total_declines": total,
                "soft_ratio": round(soft / total, 4) if total > 0 else 0.0,
            },
        }
        yield json.dumps(enriched)


# ══════════════════════════════════════════════
# 4.  Windowed Aggregations (5‑min tumbling)
# ══════════════════════════════════════════════

class MerchantWindowAggregate(AggregateFunction):
    """Per‑merchant stats over a tumbling window."""

    def create_accumulator(self):
        return {
            "merchant_id": "", "total_events": 0, "auth_attempts": 0,
            "approvals": 0, "declines": 0, "soft_declines": 0,
            "hard_declines": 0, "captures": 0, "reversals": 0,
            "total_amount": 0.0, "unique_banks": set(),
        }

    def add(self, value: dict, acc: dict):
        acc["merchant_id"] = value.get("merchant_id", acc["merchant_id"])
        acc["total_events"] += 1
        acc["total_amount"] += float(value.get("amount", 0))
        acc["unique_banks"].add(value.get("issuer_bank", ""))
        et, st, dc = value.get("event_type"), value.get("status"), value.get("decline_code")
        if et == "authorization":
            acc["auth_attempts"] += 1
            if st == "success":
                acc["approvals"] += 1
        elif et == "decline":
            acc["declines"] += 1
            cat = categorize_decline(dc)
            if cat == "soft":
                acc["soft_declines"] += 1
            elif cat == "hard":
                acc["hard_declines"] += 1
        elif et == "capture":
            acc["captures"] += 1
        elif et == "reversal":
            acc["reversals"] += 1
        return acc

    def get_result(self, acc: dict):
        aa = acc["auth_attempts"]
        decl = acc["declines"]
        appr = acc["approvals"]
        return {
            "metric": "merchant_window_stats",
            "merchant_id": acc["merchant_id"],
            "total_events": acc["total_events"],
            "auth_attempts": aa,
            "approvals": appr,
            "auth_rate": round(appr / aa, 4) if aa > 0 else 0.0,
            "declines": decl,
            "soft_declines": acc["soft_declines"],
            "hard_declines": acc["hard_declines"],
            "soft_decline_ratio": round(acc["soft_declines"] / decl, 4) if decl > 0 else 0.0,
            "captures": acc["captures"],
            "reversals": acc["reversals"],
            "capture_rate": round(acc["captures"] / appr, 4) if appr > 0 else 0.0,
            "total_amount": round(acc["total_amount"], 2),
            "unique_banks": len(acc["unique_banks"]),
            "timestamp": time.time(),
        }

    def merge(self, a: dict, b: dict):
        for k in ("total_events", "auth_attempts", "approvals", "declines",
                  "soft_declines", "hard_declines", "captures", "reversals"):
            a[k] += b[k]
        a["total_amount"] += b["total_amount"]
        a["unique_banks"].update(b["unique_banks"])
        return a


class BankWindowAggregate(AggregateFunction):
    """Per‑bank stats over a tumbling window."""

    def create_accumulator(self):
        return {
            "issuer_bank": "", "total_events": 0, "auth_attempts": 0,
            "approvals": 0, "declines": 0, "soft_declines": 0,
            "hard_declines": 0, "captures": 0, "reversals": 0,
            "total_amount": 0.0, "unique_merchants": set(),
        }

    def add(self, value: dict, acc: dict):
        acc["issuer_bank"] = value.get("issuer_bank", acc["issuer_bank"])
        acc["total_events"] += 1
        acc["total_amount"] += float(value.get("amount", 0))
        acc["unique_merchants"].add(value.get("merchant_id", ""))
        et, st, dc = value.get("event_type"), value.get("status"), value.get("decline_code")
        if et == "authorization":
            acc["auth_attempts"] += 1
            if st == "success":
                acc["approvals"] += 1
        elif et == "decline":
            acc["declines"] += 1
            cat = categorize_decline(dc)
            if cat == "soft":
                acc["soft_declines"] += 1
            elif cat == "hard":
                acc["hard_declines"] += 1
        elif et == "capture":
            acc["captures"] += 1
        elif et == "reversal":
            acc["reversals"] += 1
        return acc

    def get_result(self, acc: dict):
        aa = acc["auth_attempts"]
        decl = acc["declines"]
        appr = acc["approvals"]
        return {
            "metric": "bank_window_stats",
            "issuer_bank": acc["issuer_bank"],
            "total_events": acc["total_events"],
            "auth_attempts": aa,
            "approvals": appr,
            "auth_rate": round(appr / aa, 4) if aa > 0 else 0.0,
            "declines": decl,
            "soft_declines": acc["soft_declines"],
            "hard_declines": acc["hard_declines"],
            "soft_decline_ratio": round(acc["soft_declines"] / decl, 4) if decl > 0 else 0.0,
            "captures": acc["captures"],
            "reversals": acc["reversals"],
            "total_amount": round(acc["total_amount"], 2),
            "unique_merchants": len(acc["unique_merchants"]),
            "timestamp": time.time(),
        }

    def merge(self, a: dict, b: dict):
        for k in ("total_events", "auth_attempts", "approvals", "declines",
                  "soft_declines", "hard_declines", "captures", "reversals"):
            a[k] += b[k]
        a["total_amount"] += b["total_amount"]
        a["unique_merchants"].update(b["unique_merchants"])
        return a


# ══════════════════════════════════════════════
# 5.  Payment Funnel Analysis
# ══════════════════════════════════════════════
#
# Stateful per‑merchant tracker for the payment lifecycle:
#   Authorisation → Capture → Reversal
# ══════════════════════════════════════════════

class FunnelAnalysisFunction(KeyedProcessFunction):
    """
    Track payment funnel stages per merchant.
    Emits conversion rates at each lifecycle step.
    """

    def open(self, runtime_context):
        self.auth_count = runtime_context.get_state(
            ValueStateDescriptor("funnel_auth_count", Types.LONG())
        )
        self.capture_count = runtime_context.get_state(
            ValueStateDescriptor("funnel_capture_count", Types.LONG())
        )
        self.reversal_count = runtime_context.get_state(
            ValueStateDescriptor("funnel_reversal_count", Types.LONG())
        )

    def process_element(self, value: dict, ctx):
        merchant = value.get("merchant_id", "unknown")
        event_type = value.get("event_type", "")
        status = value.get("status", "")

        auth = self.auth_count.value() or 0
        capture = self.capture_count.value() or 0
        reversal = self.reversal_count.value() or 0

        if event_type == "authorization":
            auth += 1
            self.auth_count.update(auth)
        elif event_type == "capture" and status == "success":
            capture += 1
            self.capture_count.update(capture)
        elif event_type == "reversal" and status == "success":
            reversal += 1
            self.reversal_count.update(reversal)

        funnel = {
            "metric": "payment_funnel",
            "merchant_id": merchant,
            "authorizations": auth,
            "captures": capture,
            "reversals": reversal,
            "auth_to_capture_rate": round(capture / auth, 4) if auth > 0 else 0.0,
            "capture_to_reversal_rate": round(reversal / capture, 4) if capture > 0 else 0.0,
            "overall_conversion": round(capture / auth, 4) if auth > 0 else 0.0,
            "timestamp": time.time(),
        }
        yield json.dumps(funnel)


# ══════════════════════════════════════════════
# 6.  Main Job Builder
# ══════════════════════════════════════════════

def payment_analytics_job():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)

    # ── Kafka Source ──
    kafka_source = (
        KafkaSource.builder()
        .set_bootstrap_servers("kafka:29092")
        .set_topics("payment-events")
        .set_group_id("flink-payment-analytics-group")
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
    parsed = raw_stream.map(
        ParsePaymentEvent(), type_info=Types.MAP(Types.STRING(), Types.STRING())
    )

    WINDOW_SEC = 300  # 5‑minute tumbling windows

    # ── Pipeline 1: Real‑time Authorisation Rate (per‑merchant) ──
    (
        parsed
        .key_by(lambda e: e.get("merchant_id", "unknown"))
        .process(AuthorizationRateFunction())
        .print("[Auth Rate • Merchant]")
    )

    # ── Pipeline 1b: Real‑time Authorisation Rate (per‑bank) ──
    (
        parsed
        .key_by(lambda e: e.get("issuer_bank", "unknown"))
        .process(AuthorizationRateFunction())
        .print("[Auth Rate • Bank]")
    )

    # ── Pipeline 2: Decline Categorisation (per merchant|bank) ──
    (
        parsed
        .key_by(lambda e: f"{e.get('merchant_id', '')}|{e.get('issuer_bank', '')}")
        .process(DeclineCategorizationFunction())
        .print("[Decline Analysis]")
    )

    # ── Pipeline 3: Merchant Window Stats (5‑min tumbling) ──
    (
        parsed
        .key_by(lambda e: e.get("merchant_id", "unknown"))
        .window(TumblingProcessingTimeWindows.of(Time.seconds(WINDOW_SEC)))
        .aggregate(MerchantWindowAggregate())
        .print("[Merchant Window Stats]")
    )

    # ── Pipeline 4: Bank Window Stats (5‑min tumbling) ──
    (
        parsed
        .key_by(lambda e: e.get("issuer_bank", "unknown"))
        .window(TumblingProcessingTimeWindows.of(Time.seconds(WINDOW_SEC)))
        .aggregate(BankWindowAggregate())
        .print("[Bank Window Stats]")
    )

    # ── Pipeline 5: Payment Funnel Analysis (per‑merchant) ──
    (
        parsed
        .key_by(lambda e: e.get("merchant_id", "unknown"))
        .process(FunnelAnalysisFunction())
        .print("[Funnel Analysis]")
    )

    env.execute("Enhanced Payment Funnel Analytics")


if __name__ == "__main__":
    payment_analytics_job()
