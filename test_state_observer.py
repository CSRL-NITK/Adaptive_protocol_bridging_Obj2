from datetime import datetime, timezone
from datetime import timedelta
from state_observer import (
    observe_message_state,
    observe_delivery_state,
    observe_failure_state,
    check_tcp_endpoint,
)


def make_message(timestamp="2026-10-28T12:00:00Z"):
    return {
        "message_id": "test-001",
        "canonical_message": {
            "observation_id": "test-001",
            "domain": "smart_water",
            "protocol": "OPC_UA",
            "timestamp": timestamp,
        },
        "qos": {
            "message_category": "ROUTINE_TELEMETRY",
            "priority": 3,
            "deadline_ms": 5000,
            "expiry_ms": 10000,
            "retry_budget": 2,
            "acknowledgement_required": True,
        },
        "measurements": {"payload_size_bytes": 120},
        "delivery_runtime": {
            "attempt_count": 0,
            "acknowledgement_status": "PENDING",
        },
    }


def test_message_state_within_deadline():
    now = datetime(2026, 10, 28, 12, 0, 1, tzinfo=timezone.utc)
    state = observe_message_state(make_message(), now=now)

    assert state["message_age_ms"] == 1000.0
    assert state["deadline_remaining_ms"] == 4000.0
    assert state["deadline_already_missed"] is False
    assert state["expired"] is False
    assert state["priority"] == 3


def test_message_state_does_not_trust_unverified_runtime_pending_status():
    state = observe_message_state(make_message())
    assert state["acknowledgement_status"] == "UNKNOWN"


def test_message_state_uses_explicit_delivery_acknowledgement():
    state = observe_message_state(
        make_message(),
        delivery_history={"acknowledged": True, "attempt_count": 1},
    )
    assert state["acknowledgement_status"] == "ACKNOWLEDGED"


def test_expired_message_is_detected():
    now = datetime(2026, 10, 28, 12, 0, 11, tzinfo=timezone.utc)
    state = observe_message_state(make_message(), now=now)

    assert state["expired"] is True
    assert state["deadline_already_missed"] is True


def test_missing_message_is_not_measured():
    state = observe_message_state(None)
    assert state["status"] == "NOT_MEASURED"


def test_invalid_timestamp_keeps_age_unknown():
    state = observe_message_state(make_message("not-a-timestamp"))

    assert state["message_age_ms"] is None
    assert state["deadline_remaining_ms"] is None
    assert state["timestamp_note"] == "timestamp_invalid"


def test_delivery_state_does_not_invent_acknowledgement():
    state = observe_delivery_state()

    assert state["status"] == "NOT_MEASURED"
    assert state["acknowledged"] is None
    assert state["latency_ms"] is None


def test_delivery_state_uses_supplied_record():
    state = observe_delivery_state({
        "attempt_count": 2,
        "acknowledged": True,
        "latency_ms": 120.5,
        "consecutive_failures": 0,
    })

    assert state["acknowledged"] is True
    assert state["attempt_count"] == 2
    assert state["latency_ms"] == 120.5


def test_failure_state_respects_retry_budget():
    message_state = {"retry_budget": 2, "expired": False}
    delivery = {
        "attempt_count": 2,
        "consecutive_failures": 1,
        "error": "timeout",
    }

    state = observe_failure_state(message_state, delivery)

    assert state["retry_budget_remaining"] == 1
    assert state["consecutive_failures"] == 1
    assert state["last_error"] == "timeout"


def test_tcp_probe_returns_structured_result(monkeypatch):
    import state_observer

    def fake_connection(*args, **kwargs):
        class FakeSocket:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

        return FakeSocket()

    monkeypatch.setattr(state_observer.socket, "create_connection", fake_connection)

    result = check_tcp_endpoint("127.0.0.1", 9092)

    assert result["measurement_status"] == "MEASURED"
    assert result["reachable"] is True
    assert result["tcp_connect_latency_ms"] is not None
    assert result["error"] is None
def test_naive_timestamp_is_interpreted_as_ist():
    # 12:00 IST equals 06:30 UTC.
    now = datetime(2026, 10, 28, 6, 30, 1, tzinfo=timezone.utc)

    state = observe_message_state(
        make_message("2026-10-28T12:00:00"),
        now=now,
    )

    assert state["message_age_ms"] == 1000.0
    assert state["deadline_remaining_ms"] == 4000.0


def test_explicit_utc_offset_is_respected():
    now = datetime(2026, 10, 28, 6, 30, 1, tzinfo=timezone.utc)

    state = observe_message_state(
        make_message("2026-10-28T12:00:00+05:30"),
        now=now,
    )

    assert state["message_age_ms"] == 1000.0


def test_exact_deadline_and_expiry_boundaries():
    deadline_now = datetime(
        2026, 10, 28, 12, 0, 5, tzinfo=timezone.utc
    )
    deadline_state = observe_message_state(
        make_message("2026-10-28T12:00:00Z"),
        now=deadline_now,
    )

    assert deadline_state["message_age_ms"] == 5000.0
    assert deadline_state["deadline_remaining_ms"] == 0.0
    assert deadline_state["deadline_already_missed"] is False

    expiry_now = datetime(
        2026, 10, 28, 12, 0, 10, tzinfo=timezone.utc
    )
    expiry_state = observe_message_state(
        make_message("2026-10-28T12:00:00Z"),
        now=expiry_now,
    )

    assert expiry_state["message_age_ms"] == 10000.0
    assert expiry_state["expiry_remaining_ms"] == 0.0
    assert expiry_state["expired"] is False


def test_future_timestamp_is_detected_as_negative_age():
    now = datetime(2026, 10, 28, 12, 0, 0, tzinfo=timezone.utc)

    state = observe_message_state(
        make_message("2026-10-28T12:00:01Z"),
        now=now,
    )

    assert state["message_age_ms"] == -1000.0


def test_invalid_timestamp_is_partially_measured():
    state = observe_message_state(make_message("invalid"))
    assert state["status"] == "PARTIALLY_MEASURED"


def test_future_timestamp_sets_clock_skew_flag():
    now = datetime(2026, 10, 28, 12, 0, 0, tzinfo=timezone.utc)
    state = observe_message_state(make_message("2026-10-28T12:00:01Z"), now=now)
    assert state["clock_skew_detected"] is True
    assert state["timestamp_note"] == "future_timestamp_or_clock_skew"


def test_empty_delivery_record_is_not_claimed_as_measured():
    state = observe_delivery_state({})
    assert state["status"] == "PARTIALLY_MEASURED"
    assert state["acknowledged"] is None


def test_delivery_latency_can_be_calculated_from_explicit_event_timestamps():
    state = observe_delivery_state({
        "send_timestamp": "2026-10-28T12:00:00Z",
        "acknowledgement_timestamp": "2026-10-28T12:00:00.250Z",
        "acknowledged": True,
    })
    assert state["latency_ms"] == 250.0
    assert state["acknowledgement_status"] == "ACKNOWLEDGED"


def test_retry_budget_counts_retries_after_initial_attempt():
    message_state = {"retry_budget": 2, "expired": False}
    delivery = {
        "attempt_count": 3,
        "consecutive_failures": 3,
        "error": "timeout",
    }
    state = observe_failure_state(message_state, delivery)
    assert state["retry_budget_remaining"] == 0
    assert state["retry_budget_semantics"] == "retries_after_initial_attempt"


def test_network_interface_collector_returns_structured_status():
    from state_observer import measure_network_interfaces
    state = measure_network_interfaces()
    assert state["measurement_status"] in {"MEASURED", "NOT_MEASURED"}
    assert isinstance(state["interfaces"], list)
