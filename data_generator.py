"""
Payment Event Data Generator
-----------------------------
Generates realistic, coherent payment lifecycles following a state machine.
Each payment_id follows: Authorization → (Capture | Decline) → (Reversal)
This mirrors real payment processing in platforms like Google Pay.
"""

from pydantic import BaseModel
from enum import Enum
import random
import time
import uuid


# ──────────────────────────────────────────────
# 1. Payment Event Model
# ──────────────────────────────────────────────

class EventType(str, Enum):
    """The type of payment event in the lifecycle."""
    AUTHORIZATION = "authorization"  # First step: request to authorize payment
    CAPTURE = "capture"              # Second step: capture funds after approval
    REVERSAL = "reversal"            # Optional step: refund/void after capture
    DECLINE = "decline"              # Terminal: payment rejected


class PaymentStatus(str, Enum):
    SUCCESS = "success"
    FAILED = "failed"


class PaymentEvent(BaseModel):
    """
    A single payment event in the lifecycle of a transaction.
    Multiple events share the same payment_id to form a complete lifecycle.
    """
    payment_id: str        # Unique identifier for the purchase intent (shared across lifecycle)
    auth_id: str           # Unique identifier for this specific authorization attempt
    merchant_id: str       # The merchant processing the payment
    event_type: EventType  # Where we are in the payment lifecycle
    timestamp: float       # When the event occurred (epoch)
    amount: float          # Transaction amount
    currency: str          # Currency code (e.g., SGD, USD)
    status: PaymentStatus  # Whether the operation succeeded or failed
    decline_code: str | None = None  # Decline reason code (only for failed events)
    country: str           # Country of the transaction
    issuer_bank: str       # The customer's bank that issued the card


# ──────────────────────────────────────────────
# 2. Configuration
# ──────────────────────────────────────────────

# Real Singapore merchants
MERCHANTS = [
    "FairPrice Group",
    "Grab Holdings",
    "Shopee SG",
    "Lazada SG",
    "FoodPanda SG",
]

# Singapore issuer banks
ISSUER_BANKS = [
    "DBS Bank",
    "OCBC Bank",
    "UOB Bank",
    "Standard Chartered Singapore",
    "Citibank Singapore",
]

# Decline codes:
#   Soft declines (retryable): temporary issues like bank timeout
#   Hard declines (non-retryable): insufficient funds, card issues
SOFT_DECLINE_CODES = ["12", "96"]   # 12=soft decline, 96=system error
HARD_DECLINE_CODES = ["51", "05"]   # 51=insufficient funds, 05=do not honor

DECLINE_CODES = SOFT_DECLINE_CODES + HARD_DECLINE_CODES


# ──────────────────────────────────────────────
# 3. Payment Lifecycle State Machine
# ──────────────────────────────────────────────

class PaymentSession:
    """
    Manages the lifecycle of a single payment from start to completion.
    
    State machine:
    
        [Authorization] ──success──▶ [Capture] ──optional──▶ [Reversal]
                         │                                      │
                         ▼                                      ▼
                      [Decline]                               [End]
                         │
                         ▼
                     [Soft Decline?]
                         │
                         ▼
                   [Retry Auth] ──success──▶ ...
    
    A payment follows these rules:
    - Always starts with an Authorization
    - Authorization can succeed → Capture or fail → Decline
    - After Capture, optionally a Reversal (refund)
    - Hard declines are terminal (do not retry)
    - Soft declines can be retried with a new authorization attempt
    """

    def __init__(self, merchant_id: str, issuer_bank: str, country: str, currency: str):
        # Core payment attributes (shared across all events in this lifecycle)
        self.payment_id = str(uuid.uuid4())
        self.merchant_id = merchant_id
        self.issuer_bank = issuer_bank
        self.country = country
        self.currency = currency
        self.amount = round(random.uniform(10.0, 1000.0), 2)

        # State tracking
        self.is_captured = False
        self.is_reversed = False
        self.is_declined = False
        self.is_soft_decline = False
        self.events: list[PaymentEvent] = []

    def _make_event(self, event_type: EventType, status: PaymentStatus, decline_code: str | None = None) -> PaymentEvent:
        """Helper to create a PaymentEvent with shared session attributes."""
        return PaymentEvent(
            payment_id=self.payment_id,
            auth_id=str(uuid.uuid4()),
            merchant_id=self.merchant_id,
            event_type=event_type,
            timestamp=time.time(),
            amount=self.amount,
            currency=self.currency,
            status=status,
            decline_code=decline_code,
            country=self.country,
            issuer_bank=self.issuer_bank,
        )

    def generate_lifecycle(self) -> list[PaymentEvent]:
        """
        Generate a complete, coherent payment lifecycle.
        
        Returns a list of events that form a valid state machine transition.
        """
        # Step 1: Always start with Authorization
        # ------------------------------------------------------------
        # ~80% chance of success, ~20% chance of decline
        auth_success = random.random() < 0.80

        if auth_success:
            # Authorization approved → proceed to Capture
            event = self._make_event(EventType.AUTHORIZATION, PaymentStatus.SUCCESS)
            self.events.append(event)

            # Step 2: Capture the funds
            event = self._make_event(EventType.CAPTURE, PaymentStatus.SUCCESS)
            self.events.append(event)
            self.is_captured = True

            # Step 3: Optionally issue a Reversal (refund)
            # ~15% of captured payments get refunded
            if random.random() < 0.15:
                event = self._make_event(EventType.REVERSAL, PaymentStatus.SUCCESS)
                self.events.append(event)
                self.is_reversed = True

        else:
            # Authorization declined
            # ------------------------------------------------------------
            # Decide if it's a soft decline (retryable) or hard decline (terminal)
            is_soft = random.random() < 0.40  # 40% of declines are soft

            if is_soft:
                # Soft decline → can retry
                decline_code = random.choice(SOFT_DECLINE_CODES)
                event = self._make_event(EventType.DECLINE, PaymentStatus.FAILED, decline_code)
                self.events.append(event)
                self.is_declined = True
                self.is_soft_decline = True

                # Retry the authorization after a short delay
                # Retry has ~70% success rate
                retry_success = random.random() < 0.70
                if retry_success:
                    # Retry succeeded → proceed to Capture
                    event = self._make_event(EventType.AUTHORIZATION, PaymentStatus.SUCCESS)
                    self.events.append(event)

                    event = self._make_event(EventType.CAPTURE, PaymentStatus.SUCCESS)
                    self.events.append(event)
                    self.is_captured = True
                else:
                    # Retry also failed → terminal
                    decline_code = random.choice(HARD_DECLINE_CODES)
                    event = self._make_event(EventType.DECLINE, PaymentStatus.FAILED, decline_code)
                    self.events.append(event)

            else:
                # Hard decline → terminal, no retry
                decline_code = random.choice(HARD_DECLINE_CODES)
                event = self._make_event(EventType.DECLINE, PaymentStatus.FAILED, decline_code)
                self.events.append(event)
                self.is_declined = True

        return self.events


# ──────────────────────────────────────────────
# 4. Factory: Generate Many Payment Lifecycles
# ──────────────────────────────────────────────

def generate_payment_lifecycle() -> list[PaymentEvent]:
    """
    Generate a single coherent payment lifecycle.

    Returns a list of events that share the same payment_id
    and follow the payment state machine.
    """
    session = PaymentSession(
        merchant_id=random.choice(MERCHANTS),
        issuer_bank=random.choice(ISSUER_BANKS),
        country="SG",
        currency=random.choice(["SGD", "SGD", "SGD", "USD"]),  # Mostly SGD for Singapore
    )
    return session.generate_lifecycle()


def generate_batch(num_lifecycles: int = 10) -> list[PaymentEvent]:
    """Generate multiple independent payment lifecycles."""
    all_events = []
    for _ in range(num_lifecycles):
        lifecycle = generate_payment_lifecycle()
        all_events.extend(lifecycle)
    return all_events


# ──────────────────────────────────────────────
# 5. Summary & Reporting
# ──────────────────────────────────────────────

def print_lifecycle_summary(lifecycle: list[PaymentEvent]):
    """Print a human-readable summary of a payment lifecycle."""
    if not lifecycle:
        return

    first = lifecycle[0]
    last = lifecycle[-1]

    steps = " → ".join([e.event_type.value for e in lifecycle])
    outcome = "✅ Captured" if any(e.event_type == EventType.CAPTURE and e.status == PaymentStatus.SUCCESS for e in lifecycle) else \
              "🔁 Reversed" if any(e.event_type == EventType.REVERSAL for e in lifecycle) else \
              "❌ Declined"

    print(f"  [{first.payment_id[:8]}...] "
          f"{first.merchant_id:25s} "
          f"${first.amount:>7.2f} "
          f"{steps:50s} "
          f"{outcome}")


def print_stats(lifecycles: list[list[PaymentEvent]]):
    """Print aggregate statistics across multiple lifecycles."""
    total = len(lifecycles)
    captured = sum(1 for lc in lifecycles if any(e.event_type == EventType.CAPTURE for e in lc))
    declined = sum(1 for lc in lifecycles if any(e.event_type == EventType.DECLINE for e in lc))
    reversed_ = sum(1 for lc in lifecycles if any(e.event_type == EventType.REVERSAL for e in lc))
    retried = sum(1 for lc in lifecycles
                  if sum(1 for e in lc if e.event_type == EventType.AUTHORIZATION) > 1)

    print(f"\n📊 Summary ({total} payments):")
    print(f"  Captured:      {captured:3d} ({captured/total*100:.0f}%)")
    print(f"  Declined:      {declined:3d} ({declined/total*100:.0f}%)")
    print(f"  Reversed:      {reversed_:3d} ({reversed_/total*100:.0f}%)")
    print(f"  Retried:       {retried:3d} ({retried/total*100:.0f}%)")


# ──────────────────────────────────────────────
# 6. Main: Example Usage
# ──────────────────────────────────────────────

if __name__ == "__main__":
    print("=" * 80)
    print("💳 Realistic Payment Lifecycle Generator")
    print("=" * 80)

    # Generate 15 payment lifecycles
    num_payments = 15
    print(f"\nGenerating {num_payments} payment lifecycles...\n")

    lifecycles = []
    for i in range(num_payments):
        lifecycle = generate_payment_lifecycle()
        lifecycles.append(lifecycle)

        # Print each lifecycle summary
        print_lifecycle_summary(lifecycle)

        # Print detailed events for the first lifecycle
        if i == 0:
            print(f"\n📋 Detailed events for payment [{lifecycle[0].payment_id[:8]}...]:")
            for event in lifecycle:
                print(f"  {event.model_dump_json(indent=4)}")
            print()

        # Small delay between lifecycles for realistic timestamps
        time.sleep(random.uniform(0.05, 0.2))

    # Print aggregate stats
    print_stats(lifecycles)
