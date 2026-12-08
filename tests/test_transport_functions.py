import json
import threading
from unittest.mock import Mock

import pytest

import http_delivery_worker as http_worker
import mqtt_delivery_worker as mqtt_worker


class FakeResponse:
    def __init__(self, payload):
        self.payload = json.dumps(payload).encode()

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self.payload


class FakePublishInfo:
    rc = 0

    def wait_for_publish(self, timeout):
        pass

    def is_published(self):
        return True


class FakeMQTTClient:
    def __init__(self, ack):
        self.ack = ack

    def publish(self, topic, payload, qos):
        mqtt_worker.on_message(
            None, None,
            type("Message", (), {
                "payload": json.dumps(self.ack).encode()
            })()
        )
        return FakePublishInfo()


def test_http_accepts_valid_application_ack(monkeypatch):
    message = {"message_id": "http-001"}

    monkeypatch.setattr(
        http_worker.urllib.request,
        "urlopen",
        lambda *args, **kwargs: FakeResponse({
            "acknowledged": True,
            "message_id": "http-001",
        }),
    )

    ack, latency, timestamp = http_worker.send_http(message)

    assert ack["message_id"] == "http-001"
    assert latency >= 0
    assert timestamp


@pytest.mark.parametrize("payload", [
    {"acknowledged": True, "message_id": "wrong-id"},
    {"acknowledged": False, "message_id": "http-002"},
])
def test_http_rejects_invalid_ack(monkeypatch, payload):
    monkeypatch.setattr(
        http_worker.urllib.request,
        "urlopen",
        lambda *args, **kwargs: FakeResponse(payload),
    )

    with pytest.raises(RuntimeError):
        http_worker.send_http({"message_id": "http-002"})


def test_mqtt_accepts_valid_application_ack():
    message = {"message_id": "mqtt-001"}
    client = FakeMQTTClient({
        "acknowledged": True,
        "message_id": "mqtt-001",
    })

    ack, latency, timestamp = mqtt_worker.send_mqtt(client, message)

    assert ack["message_id"] == "mqtt-001"
    assert latency >= 0
    assert timestamp
    assert "mqtt-001" not in mqtt_worker.pending_acks


def test_mqtt_rejects_wrong_application_ack_id():
    message = {"message_id": "mqtt-002"}
    client = FakeMQTTClient({
        "acknowledged": True,
        "message_id": "wrong-id",
    })

    with pytest.raises(RuntimeError, match="ACK message_id mismatch"):
        mqtt_worker.send_mqtt(client, message)

    assert "mqtt-002" not in mqtt_worker.pending_acks


def test_mqtt_broker_puback_alone_is_not_application_success(monkeypatch):
    class NoApplicationAckClient:
        def publish(self, topic, payload, qos):
            return FakePublishInfo()

    class ImmediateTimeoutEvent:
        def __init__(self):
            self.ack = None

        def wait(self, timeout):
            return False

        def set(self):
            pass

    monkeypatch.setattr(
        mqtt_worker.threading,
        "Event",
        ImmediateTimeoutEvent,
    )

    with pytest.raises(TimeoutError, match="Application ACK timeout"):
        mqtt_worker.send_mqtt(
            NoApplicationAckClient(),
            {"message_id": "mqtt-003"},
        )

    assert "mqtt-003" not in mqtt_worker.pending_acks
