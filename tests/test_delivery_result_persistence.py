import json

from delivery_event_collector import DeliveryEventCollector
from delivery_result import AckType, DeliveryResult, DeliveryStatus, make_failure_result


def test_success_result_persists_and_recovers(tmp_path):
    log = tmp_path / "events.jsonl"
    collector = DeliveryEventCollector(log)

    result = DeliveryResult(
        message_id="http-success-001",
        protocol="HTTP",
        gateway="127.0.0.1:18080",
        status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
        latency_ms=2.5,
        ack_type=AckType.APPLICATION,
        retry_count=0,
    )

    collector.record_event(
        "http-success-001", "SEND_ATTEMPT"
    )
    collector.record_event(
        "http-success-001",
        "ACK_RECEIVED",
        metadata={"delivery_result": result.to_dict()},
    )

    restored = DeliveryEventCollector(log)
    events = [json.loads(x) for x in log.read_text().splitlines()]

    saved = events[-1]["metadata"]["delivery_result"]
    assert saved["status"] == DeliveryStatus.SUCCESS_APPLICATION_ACK.value
    assert saved["ack_type"] == AckType.APPLICATION.value
    assert restored.get_delivery_history("http-success-001")["acknowledged"]


def test_failure_result_persists_and_recovers(tmp_path):
    log = tmp_path / "events.jsonl"
    collector = DeliveryEventCollector(log)

    result = make_failure_result(
        protocol="MQTT",
        message_id="mqtt-failure-001",
        error_message="Application ACK timeout",
        status=DeliveryStatus.FAILED_TIMEOUT,
        gateway="127.0.0.1:1886",
    )

    collector.record_event(
        "mqtt-failure-001", "SEND_ATTEMPT"
    )
    collector.record_event(
        "mqtt-failure-001",
        "DELIVERY_FAILED",
        error=result.error,
        metadata={"delivery_result": result.to_dict()},
    )

    restored = DeliveryEventCollector(log)
    events = [json.loads(x) for x in log.read_text().splitlines()]

    saved = events[-1]["metadata"]["delivery_result"]
    assert saved["status"] == DeliveryStatus.FAILED_TIMEOUT.value
    assert saved["ack_type"] == AckType.NONE.value
    assert not restored.get_delivery_history("mqtt-failure-001")["acknowledged"]
