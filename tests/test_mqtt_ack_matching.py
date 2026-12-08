import json
import threading

import mqtt_delivery_worker as worker


class FakeMessage:
    def __init__(self, payload):
        self.payload = json.dumps(payload).encode("utf-8")


def test_correct_ack_matches_pending_message(monkeypatch):
    event = threading.Event()
    pending = {
        "ack": None,
        "event": event,
    }

    monkeypatch.setattr(worker, "pending_acks", {"msg-001": pending})

    worker.on_message(
        None, None,
        FakeMessage({
            "message_id": "msg-001",
            "acknowledged": True,
        }),
    )

    assert event.is_set()
    assert pending["ack"]["message_id"] == "msg-001"


def test_wrong_ack_id_is_detected_with_one_pending_message(monkeypatch):
    event = threading.Event()
    pending = {
        "ack": None,
        "event": event,
    }

    monkeypatch.setattr(worker, "pending_acks", {"msg-001": pending})

    worker.on_message(
        None, None,
        FakeMessage({
            "message_id": "wrong-id",
            "acknowledged": True,
        }),
    )

    assert event.is_set()
    assert pending["ack"]["message_id"] == "wrong-id"


def test_unmatched_ack_is_not_assigned_when_multiple_messages_pending(monkeypatch):
    first_event = threading.Event()
    second_event = threading.Event()

    pending = {
        "msg-001": {"ack": None, "event": first_event},
        "msg-002": {"ack": None, "event": second_event},
    }

    monkeypatch.setattr(worker, "pending_acks", pending)

    worker.on_message(
        None, None,
        FakeMessage({
            "message_id": "wrong-id",
            "acknowledged": True,
        }),
    )

    assert not first_event.is_set()
    assert not second_event.is_set()
