import pytest
from state_encoder import StateEncoder


def test_state_encoder_produces_40_features():
    encoder = StateEncoder()
    assert encoder.num_features == 40
    assert len(encoder.FEATURE_NAMES) == 40

    sample_state = {
        "message": {
            "data_size_bytes": 500,
            "attempt_count": 1,
            "domain": "wf_test1",
            "source_protocol": "KAFKA"
        },
        "qos": {
            "priority": 2,
            "deadline_ms": 2000,
            "reliability": 0.99,
            "throughput_kbps": 15.0
        },
        "gateway": {
            "cpu_percent": 25.0,
            "memory_percent": 40.0,
            "http_available": True,
            "mqtt_available": True,
            "amqp_available": True,
            "coap_available": True,
            "opcua_available": True
        },
        "network": {
            "measured_rtt_ms": 12.5,
            "estimated_loss_rate": 0.01,
            "is_connected": True,
            "path1_rtt_ms": 20.0,   # Phase 2a
            "path2_rtt_ms": 8.0,    # Phase 2a
        },
        "failure": {
            "consecutive_failures": 0,
            "failure_rate": 0.0
        }
    }

    vec = encoder.encode(sample_state, elapsed_ms=100.0)

    assert len(vec) == 40
    for val in vec:
        assert 0.0 <= val <= 1.0


def test_state_encoder_features_reflect_state():
    encoder = StateEncoder()

    state_low_priority = {
        "qos": {"priority": 4},
        "gateway": {"http_available": False}
    }
    state_high_priority = {
        "qos": {"priority": 1},
        "gateway": {"http_available": True}
    }

    vec_low = encoder.encode(state_low_priority)
    vec_high = encoder.encode(state_high_priority)

    # Priority norm is feature 2 (index 1)
    assert vec_high[1] > vec_low[1]

    # HTTP avail is feature 7 (index 6)
    assert vec_high[6] == 1.0
    assert vec_low[6] == 0.0


def test_state_encoder_path_rtt_features():
    """Features 23 & 24 (indices 22, 23) encode per-path RTT correctly."""
    encoder = StateEncoder()

    state = {
        "network": {
            "path1_rtt_ms": 100.0,   # 100/200 = 0.5
            "path2_rtt_ms": 50.0,    # 50/200  = 0.25
        }
    }
    vec = encoder.encode(state)
    assert len(vec) == 40
    assert abs(vec[22] - 0.5) < 1e-4   # path1_rtt_norm
    assert abs(vec[23] - 0.25) < 1e-4  # path2_rtt_norm

    # Clamping at 1.0 when RTT > 200 ms
    state_high = {"network": {"path1_rtt_ms": 500.0, "path2_rtt_ms": 0.0}}
    vec_high = encoder.encode(state_high)
    assert vec_high[22] == 1.0
    assert vec_high[23] == 0.0


def test_state_encoder_accepts_observe_state_schema():
    from state_observer import observe_state, get_default_sample_message
    from qos_module import load_policies, enrich_message
    import os

    policy_path = os.path.join(os.path.dirname(__file__), "..", "qos_policies.json")
    policies = load_policies(policy_path)
    msg = enrich_message(
        {
            "observation_id": "obs_schema_01",
            "protocol": "Kafka",
            "domain": "wf_test1",
            "timestamp": "2026-11-03T11:00:00Z",
            "value": 12.5,
        },
        policies,
    )
    observed = observe_state(
        message=msg,
        delivery_history={"attempt_count": 2, "consecutive_failures": 1},
        endpoints=[],
        cpu_interval_seconds=0.05,
        protocol_availability={"http": True, "mqtt": False, "amqp": True, "coap": False, "opcua": False},
    )
    observed["qos"] = msg["qos"]

    vec = StateEncoder().encode(observed, elapsed_ms=100.0)
    assert len(vec) == 40
    assert vec[6] == 1.0   # http_avail
    assert vec[7] == 0.0   # mqtt_avail
    assert vec[8] == 1.0   # amqp_avail
    assert vec[21] == 0.4  # composite health = 2/5
    # path RTT features default gracefully (no path_endpoints provided → None)
    assert 0.0 <= vec[22] <= 1.0
    assert 0.0 <= vec[23] <= 1.0


def test_state_encoder_sdn_and_receipt_features_and_ablations():
    """Verify Omada SDN features (24..30), receipt features (31..39), and ablation switches."""
    state = {
        "qos": {"priority": 2, "deadline_ms": 2000.0, "retry_budget": 2},
        "network": {
            "path1_rtt_ms": 20.0,
            "path2_rtt_ms": 60.0,
            "path1_sdn_load": 0.85,
            "path2_sdn_load": 0.15,
            "path1_sdn_loss": 0.05,
            "path2_sdn_loss": 0.0,
        },
        "sdn_state": {
            "controller_connected": True,
            "telemetry_fresh": True,
            "active_path_id": "PATH2",
        },
        "delivery": {
            "attempt_count": 2,
            "time_since_last_attempt_ms": 500.0,
            "receipt_status": "delayed_or_broker",
            "estimated_processed_prob": 0.7,
            "duplicate_risk": True,
            "last_option_idx": 3,
            "deduplication_supported": True,
        },
        "failure": {
            "consecutive_failures": 1,
            "retry_budget": 2,
            "retry_budget_remaining": 1,
        },
    }

    vec = StateEncoder().encode(state, elapsed_ms=400.0)
    assert len(vec) == 40
    assert vec[24] == 1.0   # sdn_controller_connected
    assert vec[25] == 1.0   # sdn_telemetry_fresh
    assert abs(vec[26] - 0.85) < 1e-4  # path1_sdn_load_norm
    assert abs(vec[27] - 0.15) < 1e-4  # path2_sdn_load_norm
    assert abs(vec[28] - 0.05) < 1e-4  # path1_sdn_loss
    assert vec[30] == 1.0   # active_sdn_path_code (PATH2 -> 1.0)
    assert abs(vec[31] - 0.5) < 1e-4   # retry_budget_remaining_norm (1/2)
    assert abs(vec[32] - 0.25) < 1e-4  # time_since_last_attempt_norm (500/2000)
    assert vec[34] == 1.0   # receipt_broker_or_delayed
    assert abs(vec[36] - 0.7) < 1e-4   # estimated_processed_prob
    assert vec[37] == 1.0   # duplicate_risk_active
    assert abs(vec[38] - 0.4) < 1e-4   # last_option_idx_norm ((3+1)/10)
    assert vec[39] == 1.0   # deduplication_supported

    # RQ2 ablation disables receipt/history/uncertainty features cleanly
    vec_no_receipt = StateEncoder(disable_receipt_features=True).encode(state, elapsed_ms=400.0)
    assert len(vec_no_receipt) == 40
    assert vec_no_receipt[14] == 0.0
    assert vec_no_receipt[15] == 0.0
    assert vec_no_receipt[31:40] == [0.0] * 9
    assert vec_no_receipt[24] == 1.0  # SDN features remain active

    # Legacy 24-feature compatibility switch
    vec_24 = StateEncoder(include_sdn_recovery_features=False).encode(state, elapsed_ms=400.0)
    assert len(vec_24) == 24
