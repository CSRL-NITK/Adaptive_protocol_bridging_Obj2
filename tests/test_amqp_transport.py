import json
import threading
from unittest.mock import Mock

import pytest

import amqp_delivery_worker as amqp_worker


class FakePublishChannel:
    def __init__(self, ack_payload=None):
        self.ack_payload = ack_payload

    def basic_publish(self, exchange, routing_key, body, properties, mandatory=True):
        if self.ack_payload is not None:
            # Trigger ACK callback immediately
            body_bytes = json.dumps(self.ack_payload).encode("utf-8")
            method = type("Method", (), {"delivery_tag": 1})()
            amqp_worker.on_ack_received(
                type("Channel", (), {"basic_ack": lambda *a, **k: None})(),
                method,
                None,
                body_bytes
            )


def test_amqp_accepts_valid_application_ack():
    message_id = "amqp-test-valid-001"
    message = {"message_id": message_id}

    ack_payload = {
        "acknowledged": True,
        "message_id": message_id,
        "status": "RECEIVED_AND_STORED",
        "ack_id": "amqp-ack-123",
        "acknowledged_at": amqp_worker.utc_now()
    }

    channel = FakePublishChannel(ack_payload)
    ack, elapsed_ms, ack_ts = amqp_worker.send_amqp(channel, message, timeout_seconds=2)

    assert ack["acknowledged"] is True
    assert ack["message_id"] == message_id
    assert ack["ack_id"] == "amqp-ack-123"
    assert elapsed_ms > 0
    assert message_id not in amqp_worker.pending_acks


def test_amqp_rejects_wrong_application_ack_id():
    message_id = "amqp-test-mismatch-002"
    message = {"message_id": message_id}

    ack_payload = {
        "acknowledged": True,
        "message_id": "wrong-id-999",
        "status": "RECEIVED_AND_STORED",
        "ack_id": "amqp-ack-wrong",
    }

    channel = FakePublishChannel(ack_payload)

    with pytest.raises(RuntimeError, match="ACK message_id mismatch"):
        amqp_worker.send_amqp(channel, message, timeout_seconds=2)

    assert message_id not in amqp_worker.pending_acks


def test_amqp_timeout_when_no_application_ack():
    message_id = "amqp-test-timeout-003"
    message = {"message_id": message_id}

    # Channel that never publishes an ACK
    channel = FakePublishChannel(ack_payload=None)

    with pytest.raises(TimeoutError, match="Application ACK timeout"):
        amqp_worker.send_amqp(channel, message, timeout_seconds=0.2)

    assert message_id not in amqp_worker.pending_acks
