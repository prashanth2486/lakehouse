from datetime import date

from ingestion.event_factory import EventFactory, generate_event


def test_generate_event_has_required_fields() -> None:
    event = generate_event()

    assert "event_id" in event
    assert "event_type" in event
    assert "event_ts" in event


def test_generate_event_type_is_supported() -> None:
    event = generate_event()
    assert event["event_type"] in {"order_created", "payment_completed", "page_view"}


def test_deterministic_generation_for_same_batch() -> None:
    factory_a = EventFactory(event_date=date(2026, 4, 20), batch_id="batch-123", seed="batch-123")
    factory_b = EventFactory(event_date=date(2026, 4, 20), batch_id="batch-123", seed="batch-123")

    first_a = factory_a.generate_event()
    first_b = factory_b.generate_event()
    assert first_a["event_id"] == first_b["event_id"]
    assert first_a["event_ts"] == first_b["event_ts"]
