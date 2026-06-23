# Data Generator: Payment Lifecycle Engine

This document explains how the payment event data generator works, its architecture, and how to use it.

## Overview

The `data_generator.py` script produces **realistic, coherent payment lifecycles** that follow a state machine — mirroring real payment processing in platforms like Google Pay.

Unlike a naive generator that produces random, disconnected events, this generator ensures each `payment_id` follows a valid transaction flow.

## State Machine

Every payment starts with an **Authorization** and follows one of these paths:

```mermaid
stateDiagram-v2
    direction LR
    [*] --> Authorization
    
    Authorization --> Capture: ✅ Success (80%)
    Authorization --> Decline: ❌ Failed (20%)
    
    Decline --> SoftDecline: 🔄 Retryable (40%)
    Decline --> HardDecline: 🛑 Terminal (60%)
    
    SoftDecline --> RetryAuthorization: 🔁 Retry
    RetryAuthorization --> Capture: ✅ Retry success (70%)
    RetryAuthorization --> HardDecline: ❌ Retry failed (30%)
    
    Capture --> Reversal: 🔙 Refund (15%)
    Capture --> [*]: ✅ Complete (85%)
    
    Reversal --> [*]: ✅ Refunded
    HardDecline --> [*]: 🛑 Rejected
```

### Possible Lifecycle Outcomes

| # | Lifecycle Flow | Example |
|---|---------------|---------|
| 1 | Authorization ✅ → Capture ✅ | Normal successful payment |
| 2 | Authorization ✅ → Capture ✅ → Reversal ✅ | Payment then refunded |
| 3 | Authorization ❌ → Decline (soft, code=12) → Retry Auth ✅ → Capture ✅ | Soft decline recovered |
| 4 | Authorization ❌ → Decline (soft, code=96) → Retry Auth ❌ → Decline (hard) | Soft decline → terminal |
| 5 | Authorization ❌ → Decline (hard, code=51) | Hard decline, no retry |
| 6 | Authorization ❌ → Decline (hard, code=05) | Hard decline, no retry |

## Models

### PaymentEvent

| Field | Type | Description |
|-------|------|-------------|
| `payment_id` | `str` | Unique identifier for the purchase intent (shared across lifecycle) |
| `auth_id` | `str` | Unique identifier for this specific authorization attempt |
| `merchant_id` | `str` | The merchant processing the payment (e.g., FairPrice Group, Grab) |
| `event_type` | `EventType` | Where we are in the lifecycle: `authorization`, `capture`, `reversal`, `decline` |
| `timestamp` | `float` | Unix epoch timestamp |
| `amount` | `float` | Transaction amount (10.0 – 1000.0 SGD) |
| `currency` | `str` | Currency code (mostly SGD, occasionally USD) |
| `status` | `PaymentStatus` | `success` or `failed` |
| `decline_code` | `str \| None` | Decline code (only for failed events) |
| `country` | `str` | Country of transaction (always `SG` for this exercise) |
| `issuer_bank` | `str` | Customer's bank that issued the card |

### EventType Enum

| Value | Description |
|-------|-------------|
| `authorization` | First step — request to authorize payment |
| `capture` | Second step — capture funds after approval |
| `reversal` | Optional — refund/void after capture |
| `decline` | Terminal — payment rejected |

### PaymentStatus Enum

| Value | Description |
|-------|-------------|
| `success` | Operation completed successfully |
| `failed` | Operation failed |

## Decline Codes

| Code | Type | Meaning | Retryable? |
|------|------|---------|------------|
| `12` | Soft | Soft decline (temporary bank timeout) | ✅ Yes |
| `96` | Soft | System error (transient technical issue) | ✅ Yes |
| `51` | Hard | Insufficient funds | ❌ No |
| `05` | Hard | Do not honor (card issuer rejects) | ❌ No |

## Configuration

### Merchants (Singapore)

```python
MERCHANTS = [
    "FairPrice Group",
    "Grab Holdings",
    "Shopee SG",
    "Lazada SG",
    "FoodPanda SG",
]
```

### Issuer Banks (Singapore)

```python
ISSUER_BANKS = [
    "DBS Bank",
    "OCBC Bank",
    "UOB Bank",
    "Standard Chartered Singapore",
    "Citibank Singapore",
]
```

## API Reference

### `generate_payment_lifecycle() -> list[PaymentEvent]`

Generates a single coherent payment lifecycle. Returns a list of events that share the same `payment_id` and follow the state machine.

```python
lifecycle = generate_payment_lifecycle()
for event in lifecycle:
    print(event.event_type, event.status)
```

### `generate_batch(num_lifecycles: int = 10) -> list[PaymentEvent]`

Generates multiple independent payment lifecycles and returns all events flattened into a single list.

```python
events = generate_batch(20)  # 20 payment lifecycles
```

## How Probabilities Work

The generator uses realistic probabilities:

| Ratio | Value | Description |
|-------|-------|-------------|
| Auth success rate | ~80% | Most authorizations succeed |
| Auth decline rate | ~20% | Some authorizations are declined |
| Soft decline rate | ~40% of declines | 40% of declines are soft (retryable) |
| Hard decline rate | ~60% of declines | 60% of declines are hard (terminal) |
| Retry success rate | ~70% | Retries after soft declines mostly succeed |
| Reversal rate | ~15% of captures | 15% of successful payments are refunded |

## Running the Generator

### Test locally (print to console):

```bash
python data_generator.py
```

Sample output:
```
================================================================================
💳 Realistic Payment Lifecycle Generator
================================================================================

Generating 15 payment lifecycles...

  [a1b2c3d4...] FairPrice Group           $ 456.78  authorization → capture                     ✅ Captured
  [e5f6g7h8...] Grab Holdings             $ 123.45  authorization → capture → reversal          🔁 Reversed
  [i9j0k1l2...] Shopee SG                 $ 789.01  authorization → decline → authorization → capture ✅ Captured
  ...

📊 Summary (15 payments):
  Captured:   12 (80%)
  Declined:    3 (20%)
  Reversed:    2 (13%)
  Retried:     1 (7%)
```

### Stream to Kafka (via dedicated producer):

```bash
python kafka_producer.py
```

This runs the `kafka_producer.py` script which sends 3 sample payment lifecycles to the `payment-events` topic, then exits.

To stream continuously (simulating real-time payments), uncomment the last line in `kafka_producer.py`:

```python
# Uncomment to stream continuously:
stream_continuously(producer)
```

Or run a custom batch:

```bash
python -c "
from kafka_producer import create_producer, send_batch
producer = create_producer()
send_batch(producer, 10)  # Send 10 payment lifecycles
producer.flush()
producer.close()
"
    time.sleep(1)
```

## Idempotency & Deduplication

Because retried payments share the same `payment_id` but have different `auth_id`, your stream processor should:

- **Group by `payment_id`** to track the full lifecycle
- **Use `auth_id` as unique key** for individual authorization attempts
- **Deduplicate in window** to avoid double-counting TPV
- **Track state** per `payment_id` (Authorized → Captured → Settled)

This mirrors how real payment platforms like Google Pay handle idempotency.