from types import SimpleNamespace
import pytest

import http_delivery_worker as hw
import mqtt_delivery_worker as mw


MESSAGE = {"message_id": "worker-test-001"}


class FakeConsumer:
    def __init__(self, *args, **kwargs):
        self.poll_count = 0
        self.commit_count = 0
        self.closed = False

    def poll(self, **kwargs):
        self.poll_count += 1
        if self.poll_count == 1:
            record = SimpleNamespace(
                topic="test-topic",
                partition=0,
                offset=10,
                value={"test": True},
            )
            return {None: [record]}
        return {}

    def commit(self, *args):
        self.commit_count += 1
        if not args:
            raise RuntimeError("simulated post-ACK Kafka commit failure")

    def close(self):
        self.closed = True


class FakeIntegration:
    def __init__(self, failure_point):
        self.failure_point = failure_point
        self.events = []
        self.collector = self

    def record_event(self, **kwargs):
        self.events.append(kwargs["event_type"])

    def record_delivery_event(self, message, message_id, event_type, **kwargs):
        self.events.append(event_type)
        if self.failure_point == "ack_event":
            raise RuntimeError("simulated ACK event persistence failure")


class FakeMQTTClient:
    def connect(self, *args, **kwargs):
        pass

    def loop_start(self):
        pass

    def disconnect(self):
        pass

    def loop_stop(self):
        pass


def prepare(monkeypatch, module, failure_point):
    consumer = FakeConsumer()
    integration = FakeIntegration(failure_point)

    monkeypatch.setattr(module, "load_policies", lambda *a: {})
    monkeypatch.setattr(module, "KafkaConsumer", lambda *a, **k: consumer)
    monkeypatch.setattr(
        module, "process_kafka_record",
        lambda *a, **k: {"enriched_message": MESSAGE},
    )
    monkeypatch.setattr(
        module, "DeliveryStateIntegration",
        lambda: integration,
    )

    if module is hw:
        monkeypatch.setattr(
            module, "send_http",
            lambda message: (
                {"message_id": message["message_id"], "ack_id": "ack-1"},
                2.0,
                module.utc_now(),
            ),
        )
    else:
        monkeypatch.setattr(module, "send_mqtt", lambda client, message: (
            {"message_id": message["message_id"], "ack_id": "ack-1"},
            2.0,
            module.utc_now(),
        ))
        monkeypatch.setattr(
            module.mqtt, "Client", lambda **kwargs: FakeMQTTClient()
        )
        monkeypatch.setattr(
            module.connected, "wait", lambda timeout: True
        )

    return consumer, integration


@pytest.mark.parametrize("failure_point", ["commit", "ack_event"])
def test_http_never_records_delivery_failed_after_application_ack(
    monkeypatch, failure_point
):
    consumer, integration = prepare(monkeypatch, hw, failure_point)

    with pytest.raises(RuntimeError):
        hw.run(max_messages=1, wait_seconds=2)

    assert "SEND_ATTEMPT" in integration.events
    assert "ACK_RECEIVED" in integration.events
    assert "DELIVERY_FAILED" not in integration.events
    assert consumer.closed


@pytest.mark.parametrize("failure_point", ["commit", "ack_event"])
def test_mqtt_never_records_delivery_failed_after_application_ack(
    monkeypatch, failure_point
):
    consumer, integration = prepare(monkeypatch, mw, failure_point)

    with pytest.raises(RuntimeError):
        mw.run(max_messages=1, wait_seconds=2)

    assert "SEND_ATTEMPT" in integration.events
    assert "ACK_RECEIVED" in integration.events
    assert "DELIVERY_FAILED" not in integration.events
    assert consumer.closed
