import pytest
from protocol_adapter_base import BaseProtocolAdapter
from protocol_registry import ProtocolRegistry, create_default_registry
from action_feasibility_filter import ActionFeasibilityFilter
from delivery_result import AckType, DeliveryResult, DeliveryStatus


class MockAdapter(BaseProtocolAdapter):
    def __init__(self, name, available=True):
        super().__init__(name, "127.0.0.1", 9999)
        self._avail = available

    def deliver(self, message, qos_profile, attempt_count=1, timeout_override_s=None):
        return DeliveryResult(
            message_id=message["message_id"],
            protocol=self.name,
            gateway=f"{self.host}:{self.port}",
            status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
            latency_ms=10.0,
            ack_type=AckType.APPLICATION,
            retry_count=max(0, attempt_count - 1),
        )

    def is_available(self) -> bool:
        return self._avail


def test_registry_registration_and_retrieval():
    registry = ProtocolRegistry()
    for proto in ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"]:
        registry.register_adapter(MockAdapter(proto))

    # Phase 2a: register_adapter stores both "HTTP_PATH1" (path key) and "HTTP"
    # (plain backward-compat key), so 5 adapters produce 10 entries total.
    all_keys = registry.get_available_protocols()
    plain_keys = [k for k in all_keys if "_PATH" not in k]
    assert len(plain_keys) == 5, f"Expected 5 plain protocol keys, got {plain_keys}"

    # Lookup by plain name still works (backward compat)
    assert registry.get_adapter("HTTP") is not None
    assert registry.get_adapter("coap") is not None
    assert registry.get_adapter("OPCUA") is not None
    assert registry.get_adapter("UNKNOWN") is None

    # Lookup by (name, path) also works
    assert registry.get_adapter("HTTP", "PATH1") is not None


def test_feasibility_filter_allows_valid_action():
    registry = ProtocolRegistry()
    registry.register_adapter(MockAdapter("HTTP"))
    filter_mod = ActionFeasibilityFilter(registry)

    gateway_state = {"http_available": True}
    ok, reason = filter_mod.filter_action(
        candidate_protocol="HTTP",
        domain="wf_test1",
        remaining_deadline_ms=500.0,
        gateway_state=gateway_state
    )

    assert ok is True
    assert reason == "FEASIBLE"


def test_feasibility_filter_all_testbeds_support_5_protocols():
    registry = ProtocolRegistry()
    for domain in ("default", "hydroponics", "air_quality", "smart_water", "wf_test1", "oaq_l_03"):
        assert set(registry.get_target_supported_protocols(domain)) == {
            "HTTP", "MQTT", "AMQP", "COAP", "OPCUA"
        }


def test_feasibility_filter_rejects_unsupported_domain():
    registry = ProtocolRegistry()
    registry.register_adapter(MockAdapter("AMQP"))
    registry._target_capabilities["restricted_domain"] = ["HTTP", "MQTT", "COAP"]
    filter_mod = ActionFeasibilityFilter(registry)

    gateway_state = {"amqp_available": True}
    ok, reason = filter_mod.filter_action(
        candidate_protocol="AMQP",
        domain="restricted_domain",
        remaining_deadline_ms=500.0,
        gateway_state=gateway_state
    )

    assert ok is False
    assert "destination does not support" in reason

    # Explicit per-endpoint supported_protocols override also gates actions
    ok_ep, reason_ep = filter_mod.filter_action(
        candidate_protocol="AMQP",
        domain="hydroponics",
        remaining_deadline_ms=500.0,
        gateway_state=gateway_state,
        supported_protocols=["HTTP", "COAP"],
    )
    assert ok_ep is False
    assert "destination does not support" in reason_ep


def test_feasibility_filter_rejects_insufficient_deadline():
    registry = ProtocolRegistry()
    registry.register_adapter(MockAdapter("OPCUA"))
    filter_mod = ActionFeasibilityFilter(registry)
    # Record real observed empirical EMA latency before checking deadline margin
    filter_mod.update_observed_latency("OPCUA", 15.0, path_id="PATH1")

    gateway_state = {"opcua_available": True}
    ok, reason = filter_mod.filter_action(
        candidate_protocol="OPCUA",
        domain="wf_test1",
        remaining_deadline_ms=5.0,  # Only 5ms left vs 15ms observed EMA
        gateway_state=gateway_state
    )

    assert ok is False
    assert "Insufficient residual deadline" in reason


def test_feasibility_filter_rejects_offline_endpoint():
    registry = ProtocolRegistry()
    registry.register_adapter(MockAdapter("MQTT", available=False))
    filter_mod = ActionFeasibilityFilter(registry)

    gateway_state = {"mqtt_available": False}
    ok, reason = filter_mod.filter_action(
        candidate_protocol="MQTT",
        domain="wf_test1",
        remaining_deadline_ms=1000.0,
        gateway_state=gateway_state
    )

    assert ok is False
    assert "offline/unreachable" in reason
