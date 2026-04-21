from datetime import date

from ingestion.consume_to_landing import validate_event
from ingestion.event_factory import EventFactory


def test_validate_event_passes_for_valid_payload() -> None:
    factory = EventFactory(event_date=date(2026, 4, 20), batch_id="batch-xyz", seed="batch-xyz")
    event = factory.generate_event()
    assert validate_event(event) is None


def test_validate_event_detects_missing_required_field() -> None:
    factory = EventFactory(event_date=date(2026, 4, 20), batch_id="batch-xyz", seed="batch-xyz")
    event = factory.generate_order_created()
    event.pop("order_id")
    assert validate_event(event) == "missing_required_field:order_id"


def test_validate_event_detects_unsupported_type() -> None:
    event = {
        "event_id": "abc",
        "event_type": "unknown_event",
        "event_ts": "2026-04-20T10:00:00+00:00",
        "user_id": "user_00001",
        "session_id": "session_000001",
    }
    assert validate_event(event) == "unsupported_event_type:unknown_event"
