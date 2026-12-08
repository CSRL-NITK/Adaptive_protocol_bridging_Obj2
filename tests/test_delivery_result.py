import pytest
from delivery_result import AckType, DeliveryResult, DeliveryStatus


def make_result(**overrides):
    data = {
        "message_id": "test-001",
        "protocol": "HTTP",
        "gateway": "127.0.0.1:18080",
        "status": DeliveryStatus.SUCCESS_APPLICATION_ACK,
        "latency_ms": 1.25,
        "ack_type": AckType.APPLICATION,
        "retry_count": 0,
    }
    data.update(overrides)
    return DeliveryResult(**data)


def test_http_application_delivery():
    result = make_result()
    assert result.success is True
    assert result.is_confirmed_delivery is True
    assert result.protocol == "HTTP"


def test_mqtt_broker_ack_is_not_application_success():
    result = make_result(
        protocol="MQTT",
        gateway="127.0.0.1:1886",
        status=DeliveryStatus.FAILED_TIMEOUT,
        ack_type=AckType.BROKER,
        error_code="Application ACK timeout",
    )
    assert result.success is False
    assert result.is_confirmed_delivery is False


def test_timeout_without_ack():
    result = make_result(
        status=DeliveryStatus.FAILED_TIMEOUT,
        ack_type=AckType.NONE,
        latency_ms=None,
    )
    assert result.status == DeliveryStatus.FAILED_TIMEOUT


def test_broker_ack_cannot_be_success():
    with pytest.raises(ValueError):
        make_result(status=DeliveryStatus.SUCCESS_APPLICATION_ACK, ack_type=AckType.BROKER)


def test_boolean_attempt_count_rejected():
    with pytest.raises(ValueError):
        make_result(retry_count=True)


def test_invalid_protocol_rejected():
    with pytest.raises(ValueError):
        make_result(protocol="INVALID")


def test_negative_latency_rejected():
    with pytest.raises(ValueError):
        make_result(latency_ms=-1)
