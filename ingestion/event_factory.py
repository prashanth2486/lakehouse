"""Event generation utilities for synthetic e-commerce traffic."""

from __future__ import annotations

import random
import uuid
from datetime import UTC, date, datetime, time, timedelta
from typing import Any

COUNTRIES = ["US", "IN", "DE", "BR", "GB"]
CURRENCIES = ["USD", "INR", "EUR", "BRL", "GBP"]
PAGES = ["home", "search", "product", "cart", "checkout"]
REFERRERS = ["organic", "paid_social", "email", "direct", "affiliate"]
DEVICES = ["mobile", "desktop", "tablet"]
PAYMENT_METHODS = ["card", "upi", "net_banking", "wallet"]


class EventFactory:
    """Generate deterministic events for a given date/batch."""

    def __init__(self, event_date: date | None = None, batch_id: str | None = None, seed: str | None = None) -> None:
        self.event_date = event_date or datetime.now(UTC).date()
        self.batch_id = batch_id
        seed_value = seed or batch_id or str(uuid.uuid4())
        self.rng = random.Random(seed_value)
        self.sequence = 0

    def _event_timestamp(self) -> str:
        offset_seconds = self.rng.randint(0, 86399)
        event_ts = datetime.combine(self.event_date, time.min, tzinfo=UTC) + timedelta(seconds=offset_seconds)
        return event_ts.isoformat()

    def _event_id(self, event_type: str) -> str:
        if not self.batch_id:
            return str(uuid.uuid4())
        key = f"{self.batch_id}:{self.sequence}:{event_type}"
        return str(uuid.uuid5(uuid.NAMESPACE_URL, key))

    def _base_event(self, event_type: str) -> dict[str, Any]:
        self.sequence += 1
        return {
            "event_id": self._event_id(event_type),
            "event_type": event_type,
            "event_ts": self._event_timestamp(),
            "event_date": self.event_date.isoformat(),
            "batch_id": self.batch_id,
            "user_id": f"user_{self.rng.randint(1, 5000):05d}",
            "session_id": f"session_{self.rng.randint(1, 50000):06d}",
        }

    def generate_order_created(self) -> dict[str, Any]:
        amount = round(self.rng.uniform(10, 600), 2)
        event = self._base_event("order_created")
        event.update(
            {
                "order_id": f"ord_{self.rng.randint(1, 30000):06d}",
                "amount": amount,
                "currency": self.rng.choice(CURRENCIES),
                "item_count": self.rng.randint(1, 6),
                "country": self.rng.choice(COUNTRIES),
            }
        )
        return event

    def generate_payment_completed(self, order_id: str) -> dict[str, Any]:
        amount = round(self.rng.uniform(10, 600), 2)
        event = self._base_event("payment_completed")
        event.update(
            {
                "order_id": order_id,
                "payment_id": f"pay_{self.rng.randint(1, 50000):06d}",
                "amount": amount,
                "payment_method": self.rng.choice(PAYMENT_METHODS),
                "status": "success" if self.rng.random() > 0.1 else "failed",
            }
        )
        return event

    def generate_page_view(self) -> dict[str, Any]:
        event = self._base_event("page_view")
        event.update(
            {
                "page": self.rng.choice(PAGES),
                "referrer": self.rng.choice(REFERRERS),
                "device": self.rng.choice(DEVICES),
                "country": self.rng.choice(COUNTRIES),
            }
        )
        return event

    def generate_event(self) -> dict[str, Any]:
        event_choice = self.rng.random()
        if event_choice < 0.45:
            return self.generate_order_created()
        if event_choice < 0.75:
            order_id = f"ord_{self.rng.randint(1, 30000):06d}"
            return self.generate_payment_completed(order_id)
        return self.generate_page_view()


_default_factory = EventFactory()


def generate_event() -> dict[str, Any]:
    return _default_factory.generate_event()
