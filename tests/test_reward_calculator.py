import pytest
from delivery_result import AckType, DeliveryResult, DeliveryStatus
from reward_calculator import RewardCalculator


def test_reward_ontime_application_ack():
    calc = RewardCalculator()
    res = DeliveryResult(
        message_id="msg-001",
        protocol="HTTP",
        gateway="127.0.0.1:18080",
        status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
        latency_ms=20.0,
        ack_type=AckType.APPLICATION,
        retry_count=0,
    )
    qos_profile = {"deadline_ms": 1000.0}

    # Should give high positive reward
    reward = calc.calculate_reward(res, qos_profile)
    assert reward > 10.0


def test_reward_deadline_breach():
    calc = RewardCalculator()
    res = DeliveryResult(
        message_id="msg-002",
        protocol="HTTP",
        gateway="127.0.0.1:18080",
        status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
        latency_ms=1500.0,  # 1500ms > 1000ms deadline
        ack_type=AckType.APPLICATION,
        retry_count=0,
    )
    qos_profile = {"deadline_ms": 1000.0}

    reward = calc.calculate_reward(res, qos_profile)
    assert reward < 0.0


def test_reward_retry_penalty():
    calc = RewardCalculator()
    res_no_retry = DeliveryResult(
        message_id="msg-003a",
        protocol="MQTT",
        gateway="127.0.0.1:1886",
        status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
        latency_ms=50.0,
        ack_type=AckType.APPLICATION,
        retry_count=0,
    )
    res_with_retry = DeliveryResult(
        message_id="msg-003b",
        protocol="MQTT",
        gateway="127.0.0.1:1886",
        status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
        latency_ms=50.0,
        ack_type=AckType.APPLICATION,
        retry_count=2,
    )
    qos_profile = {"deadline_ms": 1000.0}

    r1 = calc.calculate_reward(res_no_retry, qos_profile)
    r2 = calc.calculate_reward(res_with_retry, qos_profile)
    assert r1 > r2


def test_reward_protocol_switch_penalty():
    calc = RewardCalculator()
    res = DeliveryResult(
        message_id="msg-004",
        protocol="AMQP",
        gateway="127.0.0.1:5672",
        status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
        latency_ms=30.0,
        ack_type=AckType.APPLICATION,
        retry_count=0,
    )
    qos_profile = {"deadline_ms": 1000.0}

    r_no_switch = calc.calculate_reward(res, qos_profile, is_protocol_switch=False)
    r_switch = calc.calculate_reward(res, qos_profile, is_protocol_switch=True)
    assert r_no_switch - r_switch == calc.switch_penalty


def test_reward_failure_statuses():
    calc = RewardCalculator()
    qos_profile = {"deadline_ms": 1000.0}

    r_timeout = calc.calculate_reward(
        DeliveryResult("m1", "HTTP", "local", DeliveryStatus.FAILED_TIMEOUT, 5000.0),
        qos_profile,
    )
    r_conn = calc.calculate_reward(
        DeliveryResult("m2", "HTTP", "local", DeliveryStatus.FAILED_CONNECTION, 9999.0),
        qos_profile,
    )
    r_expired = calc.calculate_reward(
        DeliveryResult("m3", "HTTP", "local", DeliveryStatus.FAILED_DEADLINE_BREACH, 2500.0),
        qos_profile,
    )

    assert r_timeout == -20.0
    assert r_conn == -25.0
    assert r_expired == -15.0
