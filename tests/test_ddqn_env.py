"""
Unit Tests for Gymnasium RL Environment (Objective 2 Phase 2a: 10-Action Multi-Path)
Validates reset(), step(action), 24-feature state encoding, 10-action masks,
multi-objective reward computation, infeasible action penalties, and offline playback.
"""

import os
import sys
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from ddqn_env import Objective2DeliveryEnv
from protocol_registry import ProtocolRegistry, ACTION_MAP
from protocol_adapter_base import BaseProtocolAdapter
from delivery_result import DeliveryResult, DeliveryStatus, AckType


class MockAdapter(BaseProtocolAdapter):
    def __init__(self, name: str, host: str = "127.0.0.1", port: int = 8080, latency: float = 12.0):
        super().__init__(name, host, port)
        self.latency = latency

    def is_available(self) -> bool:
        return True

    def deliver(self, message, qos_profile, attempt_count=1, timeout_override_s=None):
        return DeliveryResult(
            message_id=message.get("message_id", "msg_test"),
            protocol=self.name,
            gateway=f"{self.host}:{self.port}",
            status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
            latency_ms=self.latency,
            ack_type=AckType.APPLICATION,
            retry_count=attempt_count - 1
        )


def _build_full_registry(adapter_cls=MockAdapter) -> ProtocolRegistry:
    """Register 5 protocols × 2 paths = 10 adapters."""
    reg = ProtocolRegistry()
    for _, (proto, path) in sorted(ACTION_MAP.items()):
        key = f"{proto}_{path}"
        # Register each path adapter uniquely (avoid duplicate plain-key overwrite issue)
        reg.register_adapter(adapter_cls(proto, "127.0.0.1", 8080), path_id=path)
    for domain in ["oaq_l_03", "wf_test1", "default", "restricted_domain"]:
        reg._target_capabilities[domain] = ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"]
    return reg


OFFLINE_DATASET = [
    {
        "observation_id": "obs_trace_001",
        "protocol": "Kafka",
        "domain": "oaq_l_03",
        "timestamp": "2026-11-03T11:00:00Z",
        "value": 42.5,
        "field_name": "CH4"
    },
    {
        "observation_id": "obs_trace_002",
        "protocol": "Kafka",
        "domain": "wf_test1",
        "timestamp": "2026-11-03T11:00:01Z",
        "value": 18.2,
        "field_name": "flow_rate"
    }
]


class TestDDQNEnv(unittest.TestCase):

    def setUp(self):
        self.registry = _build_full_registry()
        self.env = Objective2DeliveryEnv(
            registry=self.registry,
            offline_dataset=OFFLINE_DATASET,
            disable_sdn=True,
        )

    def test_1_reset_observation_shape_and_info(self):
        """reset() returns 24-feature vector and info dict with valid 10-action mask."""
        obs, info = self.env.reset(seed=42)

        self.assertIsInstance(obs, list)
        self.assertEqual(len(obs), 40)
        for val in obs:
            self.assertGreaterEqual(val, 0.0)
            self.assertLessEqual(val, 1.0)

        self.assertIn("action_mask", info)
        self.assertIn("qos", info)
        mask = info["action_mask"]
        self.assertEqual(len(mask), 15, "Phase 2b: 15-action recovery mask expected")
        for m in mask:
            self.assertIn(m, [0, 1])

    def test_2_step_execution_and_positive_reward(self):
        """step(action=0) → HTTP_PATH1 delivers message and returns high reward."""
        obs, info = self.env.reset()
        next_obs, reward, terminated, truncated, step_info = self.env.step(action=0)  # HTTP_PATH1

        self.assertEqual(len(next_obs), 40)
        self.assertTrue(terminated)
        self.assertFalse(truncated)
        self.assertGreater(reward, 8.0)
        self.assertTrue(step_info["success"])
        self.assertEqual(step_info["protocol"], "HTTP")
        self.assertEqual(step_info["path_id"], "PATH1")
        self.assertEqual(step_info["ack_type"], "APPLICATION")

    def test_2b_step_path2_action(self):
        """step(action=5) → HTTP_PATH2 returns success and correct path label."""
        self.env.reset()
        _, reward, terminated, _, info = self.env.step(action=5)  # HTTP_PATH2
        self.assertTrue(info["success"])
        self.assertEqual(info["protocol"], "HTTP")
        self.assertEqual(info["path_id"], "PATH2")
        self.assertEqual(info["action_label"], "HTTP_PATH2")

    def test_3_offline_trace_cycling(self):
        """Environment cycles deterministically through offline dataset."""
        obs1, info1 = self.env.reset()
        self.assertEqual(info1["domain"], "oaq_l_03")

        obs2, info2 = self.env.reset()
        self.assertEqual(info2["domain"], "wf_test1")

        # Wraps around
        obs3, info3 = self.env.reset()
        self.assertEqual(info3["domain"], "oaq_l_03")

    def test_4_infeasible_action_penalty(self):
        """Selecting an unsupported protocol triggers -20.0 penalty and failure result."""
        strict_reg = ProtocolRegistry()
        strict_reg.register_adapter(MockAdapter("HTTP"), path_id="PATH1")
        strict_reg._target_capabilities["restricted_domain"] = ["HTTP"]

        strict_env = Objective2DeliveryEnv(
            registry=strict_reg,
            offline_dataset=[{
                "observation_id": "obs_strict_01",
                "protocol": "Kafka",
                "domain": "restricted_domain",
                "timestamp": "2026-11-03T11:00:00Z",
                "value": 10.0
            }]
        )

        strict_env.reset()
        # Action 4 is OPCUA_PATH1, not supported by restricted_domain
        next_obs, reward, terminated, _, info = strict_env.step(action=4)

        self.assertEqual(reward, -20.0)
        self.assertFalse(info["success"])
        self.assertEqual(info["result"]["status"], DeliveryStatus.FAILED_NO_FEASIBLE_ACTION.value)

    def test_5_mask_returns_all_zeros_when_all_offline(self):
        """When no adapters are available, get_action_mask returns all zeros."""
        class OfflineAdapter(BaseProtocolAdapter):
            def is_available(self) -> bool:
                return False

            def deliver(self, message, qos_profile, attempt_count=1, timeout_override_s=None):
                raise RuntimeError("offline")

        offline_reg = ProtocolRegistry()
        for _, (proto, path) in sorted(ACTION_MAP.items()):
            offline_reg.register_adapter(OfflineAdapter(proto, "127.0.0.1", 9999), path_id=path)
        offline_reg._target_capabilities["wf_test1"] = ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"]

        offline_env = Objective2DeliveryEnv(
            registry=offline_reg,
            offline_dataset=[OFFLINE_DATASET[1]],
        )
        obs, info = offline_env.reset()
        self.assertEqual(info["action_mask"][:14], [0] * 14)
        self.assertEqual(info["action_mask"][14], 1, "STOP_OR_EXPIRE remains safe when all delivery options offline")
        # Protocol availability features (indices 6–10) all zero
        self.assertEqual(obs[6], 0.0)
        self.assertEqual(obs[21], 0.0)

    def test_6_multi_attempt_recovery_within_episode(self):
        """Failed first attempt keeps episode open for protocol failover."""
        class FailOnceAdapter(BaseProtocolAdapter):
            def is_available(self) -> bool:
                return True

            def deliver(self, message, qos_profile, attempt_count=1, timeout_override_s=None):
                return DeliveryResult(
                    message_id=message.get("message_id", "msg_fail"),
                    protocol=self.name,
                    gateway=f"{self.host}:{self.port}",
                    status=DeliveryStatus.FAILED_TIMEOUT,
                    latency_ms=100.0,
                    ack_type=AckType.NONE,
                    error_code="simulated timeout",
                    retry_count=attempt_count - 1,
                )

        recovery_reg = ProtocolRegistry()
        recovery_reg.register_adapter(FailOnceAdapter("HTTP", "127.0.0.1", 18080), path_id="PATH1")
        recovery_reg.register_adapter(MockAdapter("MQTT"), path_id="PATH1")
        recovery_reg._target_capabilities["wf_test1"] = ["HTTP", "MQTT"]

        rec_trace = {**OFFLINE_DATASET[1], "idempotency_supported": True}
        rec_env = Objective2DeliveryEnv(
            registry=recovery_reg,
            offline_dataset=[rec_trace],
            disable_sdn=True,
        )
        rec_env.reset()

        # Attempt 1: HTTP_PATH1 fails → episode stays open (retry_budget=2)
        _, reward1, term1, _, info1 = rec_env.step(action=0)
        self.assertFalse(info1["success"])
        self.assertEqual(reward1, -20.0)
        self.assertFalse(term1)

        # Attempt 2: MQTT_PATH1 succeeds → episode terminates
        _, reward2, term2, _, info2 = rec_env.step(action=1)
        self.assertTrue(info2["success"])
        self.assertTrue(term2)
        self.assertEqual(info2["attempt_count"], 2)

    def test_7_action_map_has_10_entries(self):
        """ACTION_MAP defines exactly 10 (protocol, path) pairs."""
        self.assertEqual(len(self.env.ACTION_MAP), 10)
        protos = {p for _, (p, _) in self.env.ACTION_MAP.items()}
        paths  = {path for _, (_, path) in self.env.ACTION_MAP.items()}
        self.assertEqual(protos, {"HTTP", "MQTT", "AMQP", "COAP", "OPCUA"})
        self.assertEqual(paths, {"PATH1", "PATH2"})

    def test_8_state_dim_and_action_dim(self):
        """Environment exposes correct dimensions for Phase 2b recovery+SDN."""
        self.assertEqual(self.env.state_dim, 40)
        self.assertEqual(self.env.action_dim, 15)

    def test_9_multipath10_legacy_compatibility(self):
        """Legacy 24-feature / 10-action configuration remains supported."""
        legacy_env = Objective2DeliveryEnv(
            registry=self.registry,
            offline_dataset=OFFLINE_DATASET,
            action_mode="multipath10",
            include_sdn_recovery_features=False,
        )
        obs, info = legacy_env.reset(seed=7)
        self.assertEqual(legacy_env.state_dim, 24)
        self.assertEqual(legacy_env.action_dim, 10)
        self.assertEqual(len(obs), 24)
        self.assertEqual(len(info["action_mask"]), 10)

    def test_10_reset_clears_cross_episode_protocol_state(self):
        """reset() must clear last_action_protocol and recovery state across episodes."""
        self.env.reset(seed=10)
        _, _, _, _, info1 = self.env.step(0)
        self.assertTrue(info1["success"])
        self.assertEqual(self.env.last_action_protocol, "HTTP_PATH1")

        # Next episode resets cleanly (same action in new episode should not be a switch)
        self.env.reset(seed=11)
        self.assertIsNone(self.env.last_action_protocol)
        self.assertIsNone(self.env.last_option_idx)
        self.assertEqual(self.env.attempt_count, 0)
        _, reward_ep2, _, _, info2 = self.env.step(0)
        self.assertTrue(info2["success"])
        self.assertGreater(reward_ep2, 9.0)

    def test_11_bounded_timeout_preserves_recovery_budget_and_penalizes_timeout_ema(self):
        """Timeout shares deadline cleanly for recovery and penalizes only the failed (proto, path) EMA."""
        seen_timeouts = []

        class RecordingTimeoutAdapter(BaseProtocolAdapter):
            def is_available(self) -> bool:
                return True

            def deliver(self, message, qos_profile, attempt_count=1, timeout_override_s=None):
                seen_timeouts.append(timeout_override_s)
                return DeliveryResult(
                    message_id=message.get("message_id", "m"),
                    protocol=self.name,
                    gateway=f"{self.host}:{self.port}",
                    status=DeliveryStatus.FAILED_TIMEOUT,
                    latency_ms=2000.0,
                    ack_type=AckType.NONE,
                    error_code="timeout",
                    retry_count=attempt_count - 1,
                )

        reg = _build_full_registry()
        reg.register_adapter(RecordingTimeoutAdapter("AMQP", "127.0.0.1", 5672), path_id="PATH2")
        env = Objective2DeliveryEnv(registry=reg, offline_dataset=[OFFLINE_DATASET[1]], disable_sdn=True)
        env.reset()
        # Action 7 = AMQP_PATH2; deadline is 5000ms, retry_budget is 2 -> bounded timeout = 2.0s
        _, _, term, _, info = env.step(action=7)
        self.assertEqual(seen_timeouts, [2.0])
        self.assertFalse(term)
        self.assertGreater(info["remaining_deadline_ms"], 2500.0)
        self.assertEqual(env.feasibility_filter.get_expected_latency("AMQP", "PATH2"), 2000.0)
        self.assertEqual(env.feasibility_filter.get_expected_latency("AMQP", "PATH1"), 0.0)


if __name__ == "__main__":
    unittest.main()
