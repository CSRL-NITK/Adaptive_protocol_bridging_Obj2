"""
Comprehensive Unit Tests for Phase 2b Bounded Recovery, Action Feasibility Filter,
SDN Rerouting, Wait-for-Receipt, Duplicate Safety, Reward Shaping, Rule-Based Fallback,
and RQ2 / RQ3 Ablation Switches.
"""

import os
import sys
import time
import unittest
from typing import Any, Dict, List, Optional

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from action_feasibility_filter import ActionFeasibilityFilter
from ddqn_env import Objective2DeliveryEnv
from delivery_result import AckType, DeliveryResult, DeliveryStatus
from protocol_adapter_base import BaseProtocolAdapter
from protocol_registry import (
    ACTION_MAP,
    ProtocolRegistry,
    RECOVERY_REROUTE_PATH1_ACTION,
    RECOVERY_REROUTE_PATH2_ACTION,
    RECOVERY_RETRY_ACTION,
    RECOVERY_STOP_ACTION,
    RECOVERY_WAIT_ACTION,
)
from reward_calculator import RewardCalculator
from rule_based_fallback import RuleBasedFallbackController
from sdn_controller_base import BaseSDNController, SDNControlDecision, SDNPathTelemetry


class _MockSDNController(BaseSDNController):
    def __init__(self, verified_paths: Optional[Dict[str, bool]] = None, active: str = "PATH1"):
        self._verified = verified_paths or {"PATH1": True, "PATH2": True}
        self._active = active
        self.apply_calls: List[str] = []

    @property
    def is_connected(self) -> bool:
        return True

    @property
    def is_configured(self) -> bool:
        return True

    @property
    def active_path_id(self) -> Optional[str]:
        return self._active

    def get_configured_paths(self) -> List[str]:
        return ["PATH1", "PATH2"]

    def get_path_configs(self) -> Dict[str, Dict[str, Any]]:
        return {
            "PATH1": {"destination_host": "127.0.0.1", "http_port": 18080},
            "PATH2": {"destination_host": "127.0.0.1", "http_port": 18081},
        }

    def refresh_telemetry(self, force: bool = False) -> Dict[str, SDNPathTelemetry]:
        return {pid: self.get_path_telemetry(pid) for pid in ("PATH1", "PATH2")}

    def get_path_telemetry(self, path_id: str) -> SDNPathTelemetry:
        ver = bool(self._verified.get(path_id, False))
        return SDNPathTelemetry(
            path_id=path_id,
            controller_reachable=True,
            verified=ver,
            status="MEASURED" if ver else "UNVERIFIED",
            link_up=True,
            utilization_ratio=0.15 if path_id == "PATH2" else 0.75,
            packet_drop_rate=0.0,
            congestion_cost=0.0 if path_id == "PATH2" else 0.5,
            observed_at_epoch=time.time(),
            telemetry_age_s=0.1,
            is_stale=False,
        )

    def can_verify_path_change(self, path_id: str) -> bool:
        return bool(self._verified.get(path_id, False))

    def apply_and_verify_path(self, path_id: str, force_verify: bool = False) -> SDNControlDecision:
        self.apply_calls.append(path_id)
        if not self._verified.get(path_id, False):
            return SDNControlDecision(
                requested_path_id=path_id,
                executed=False,
                verified=False,
                control_latency_ms=4.5,
                action_taken="FAILED_UNVERIFIED",
                reason=f"Cannot verify {path_id}",
                telemetry=self.get_path_telemetry(path_id),
            )
        self._active = path_id
        return SDNControlDecision(
            requested_path_id=path_id,
            executed=True,
            verified=True,
            control_latency_ms=5.2,
            action_taken="ENABLED_POLICY_ROUTING",
            reason=f"Switched to {path_id}",
            telemetry=self.get_path_telemetry(path_id),
        )


class _ScriptedAdapter(BaseProtocolAdapter):
    def __init__(
        self,
        name: str,
        host: str = "127.0.0.1",
        port: int = 8080,
        available: bool = True,
        status: DeliveryStatus = DeliveryStatus.SUCCESS_APPLICATION_ACK,
        ack_type: AckType = AckType.APPLICATION,
        latency_ms: float = 10.0,
        late_acks_before_confirm: int = 0,
    ):
        super().__init__(name, host, port)
        self._available = available
        self._status = status
        self._ack_type = ack_type
        self._latency_ms = latency_ms
        self._late_acks_remaining = late_acks_before_confirm
        self.deliver_calls: List[Dict[str, Any]] = []

    def is_available(self) -> bool:
        return self._available

    def deliver(self, message, qos_profile, attempt_count=1, timeout_override_s=None):
        self.deliver_calls.append({"message_id": message.get("message_id"), "attempt_id": message.get("attempt_id")})
        return DeliveryResult(
            message_id=message.get("message_id", "msg"),
            protocol=self.name,
            gateway=f"{self.host}:{self.port}",
            status=self._status,
            latency_ms=self._latency_ms,
            ack_type=self._ack_type,
            retry_count=max(0, attempt_count - 1),
            error_code=None if self._status == DeliveryStatus.SUCCESS_APPLICATION_ACK else "SCRIPTED_FAIL",
        )

    def check_late_ack(self, message_id: str) -> Optional[Dict[str, Any]]:
        if self._late_acks_remaining > 0:
            self._late_acks_remaining -= 1
            return None
        if self._status == DeliveryStatus.UNCERTAIN or self._ack_type == AckType.BROKER:
            return {"acknowledged": True, "ack_id": f"ack_{message_id}"}
        return None


def _trace(domain: str = "wf_test1", dedup: bool = False):
    return {
        "observation_id": "obs_rec_01",
        "protocol": "Kafka",
        "domain": domain,
        "timestamp": "2026-11-03T11:00:00Z",
        "value": 25.0,
        "idempotency_supported": dedup,
    }


def _make_registry(adapters_by_key: Dict[str, BaseProtocolAdapter]) -> ProtocolRegistry:
    reg = ProtocolRegistry()
    for idx, (proto, path) in sorted(ACTION_MAP.items()):
        key = f"{proto}_{path}"
        adapter = adapters_by_key.get(key)
        if adapter is None:
            adapter = _ScriptedAdapter(proto, available=True)
        reg.register_adapter(adapter, path_id=path)
    reg._target_capabilities["wf_test1"] = ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"]
    return reg


class TestRecoveryAndFallback(unittest.TestCase):

    def test_1_per_path_empirical_ema_and_mask_exclusion_reasons(self):
        reg = _make_registry({})
        ff = ActionFeasibilityFilter(reg, wait_interval_ms=150.0)
        # Slow PATH2 EMA should NOT taint fast PATH1 EMA for the same protocol
        ff.update_observed_latency("HTTP", 800.0, path_id="PATH2")
        ff.update_observed_latency("HTTP", 12.0, path_id="PATH1")

        self.assertAlmostEqual(ff.get_expected_latency("HTTP", "PATH1"), 12.0)
        self.assertAlmostEqual(ff.get_expected_latency("HTTP", "PATH2"), 800.0)

        mask, reasons = ff.build_recovery_action_mask(
            domain="wf_test1",
            remaining_deadline_ms=200.0,
            gateway_state={},
            path_avail={"PATH1": True, "PATH2": True},
            sdn_reroute_verified={"PATH1": True, "PATH2": False},
            attempt_count=0,
            action_dim=15,
        )
        self.assertEqual(mask[0], 1)   # HTTP_PATH1 feasible (12ms < 200ms)
        self.assertEqual(mask[5], 0)   # HTTP_PATH2 blocked (200ms < 800ms EMA)
        self.assertIn("Insufficient residual deadline", reasons[5])
        self.assertEqual(mask[RECOVERY_WAIT_ACTION], 0)
        self.assertEqual(mask[RECOVERY_RETRY_ACTION], 0)
        self.assertEqual(mask[RECOVERY_REROUTE_PATH2_ACTION], 0)
        self.assertIn("SDN controller cannot verify", reasons[RECOVERY_REROUTE_PATH2_ACTION])
        self.assertEqual(mask[RECOVERY_STOP_ACTION], 0)

    def test_2_duplicate_risk_blocks_unsafe_retry_when_no_dedup(self):
        reg = _make_registry({})
        ff = ActionFeasibilityFilter(reg, wait_interval_ms=150.0)

        # Uncertain receipt + no deduplication -> WAIT ok, retries/switches blocked, STOP ok
        mask_no_dedup, reasons = ff.build_recovery_action_mask(
            domain="wf_test1",
            remaining_deadline_ms=1000.0,
            gateway_state={},
            path_avail={"PATH1": True, "PATH2": True},
            sdn_reroute_verified={"PATH1": True, "PATH2": True},
            attempt_count=1,
            retries_used=0,
            retry_budget=2,
            last_option_idx=1,
            last_protocol="MQTT",
            last_path_id="PATH1",
            receipt_status="delayed_or_broker",
            deduplication_supported_by_path={"PATH1": False, "PATH2": False},
            action_dim=15,
        )
        self.assertEqual(mask_no_dedup[RECOVERY_WAIT_ACTION], 1)
        self.assertEqual(mask_no_dedup[RECOVERY_RETRY_ACTION], 0)
        self.assertIn("duplicate risk", reasons[RECOVERY_RETRY_ACTION].lower())
        self.assertEqual(mask_no_dedup[RECOVERY_REROUTE_PATH2_ACTION], 0)
        self.assertEqual(mask_no_dedup[RECOVERY_STOP_ACTION], 1)

        # With deduplication confirmed on target path -> RETRY & REROUTE safely allowed
        mask_dedup, _ = ff.build_recovery_action_mask(
            domain="wf_test1",
            remaining_deadline_ms=1000.0,
            gateway_state={},
            path_avail={"PATH1": True, "PATH2": True},
            sdn_reroute_verified={"PATH1": True, "PATH2": True},
            attempt_count=1,
            retries_used=0,
            retry_budget=2,
            last_option_idx=1,
            last_protocol="MQTT",
            last_path_id="PATH1",
            receipt_status="delayed_or_broker",
            deduplication_supported_by_path={"PATH1": True, "PATH2": True},
            action_dim=15,
        )
        self.assertEqual(mask_dedup[RECOVERY_RETRY_ACTION], 1)
        self.assertEqual(mask_dedup[RECOVERY_REROUTE_PATH2_ACTION], 1)
        self.assertEqual(mask_dedup[1], 0)  # current option owned by RETRY_SAME_OPTION (11)

    def test_3_wait_for_receipt_collects_late_ack_cleanly(self):
        mqtt_p1 = _ScriptedAdapter(
            "MQTT",
            status=DeliveryStatus.UNCERTAIN,
            ack_type=AckType.BROKER,
            latency_ms=18.0,
            late_acks_before_confirm=1,
        )
        reg = _make_registry({"MQTT_PATH1": mqtt_p1})
        env = Objective2DeliveryEnv(
            registry=reg,
            sdn_controller=_MockSDNController(),
            offline_dataset=[_trace(dedup=False)],
            wait_interval_ms=50.0,
            use_real_sleep_on_wait=False,
        )
        obs, info = env.reset(seed=1)
        self.assertEqual(len(obs), 40)

        # Step 1: Dispatch MQTT_PATH1 (action 1) -> returns broker/uncertain ACK
        _, r1, term1, _, info1 = env.step(1)
        self.assertFalse(term1)
        self.assertEqual(info1["action_mask"][RECOVERY_WAIT_ACTION], 1)
        self.assertEqual(info1["action_mask"][RECOVERY_RETRY_ACTION], 0)  # Unsafe duplicate blocked!

        # Step 2: WAIT_FOR_RECEIPT -> no late ACK yet (stay open, small bounded cost)
        _, r2, term2, _, info2 = env.step(RECOVERY_WAIT_ACTION)
        self.assertFalse(term2)
        self.assertLess(r2, 0.0)
        self.assertGreater(r2, -5.0)
        self.assertEqual(info2["action_kind"], "WAIT_FOR_RECEIPT")

        # Step 3: WAIT_FOR_RECEIPT -> collects late application ACK, terminates cleanly
        _, r3, term3, _, info3 = env.step(RECOVERY_WAIT_ACTION)
        self.assertTrue(term3)
        self.assertTrue(info3["success"])
        self.assertGreater(r3, 8.0)
        self.assertEqual(mqtt_p1.deliver_calls[0]["attempt_id"][:10], info3["result"]["message_id"][:10])

    def test_4_sdn_reroute_gating_and_verified_execution(self):
        http_p1_fail = _ScriptedAdapter(
            "HTTP",
            status=DeliveryStatus.FAILED_TIMEOUT,
            ack_type=AckType.NONE,
            latency_ms=60.0,
        )
        http_p2_ok = _ScriptedAdapter("HTTP", latency_ms=14.0)
        reg = _make_registry({"HTTP_PATH1": http_p1_fail, "HTTP_PATH2": http_p2_ok})

        # First test: SDN cannot verify PATH2 -> action 13 must be masked
        unverified_sdn = _MockSDNController(verified_paths={"PATH1": True, "PATH2": False})
        env_unver = Objective2DeliveryEnv(
            registry=reg,
            sdn_controller=unverified_sdn,
            offline_dataset=[_trace(dedup=True)],
            use_real_sleep_on_wait=False,
        )
        env_unver.reset()
        _, _, _, _, info_fail = env_unver.step(0)
        self.assertEqual(info_fail["action_mask"][RECOVERY_REROUTE_PATH2_ACTION], 0)

        # Second test: SDN verifies PATH2 -> action 13 applies Omada reroute and succeeds on PATH2
        verified_sdn = _MockSDNController(verified_paths={"PATH1": True, "PATH2": True})
        env_ver = Objective2DeliveryEnv(
            registry=reg,
            sdn_controller=verified_sdn,
            offline_dataset=[_trace(dedup=True)],
            use_real_sleep_on_wait=False,
        )
        env_ver.reset()
        _, _, _, _, info1 = env_ver.step(0)
        self.assertEqual(info1["action_mask"][RECOVERY_REROUTE_PATH2_ACTION], 1)

        _, r_reroute, term, _, info_reroute = env_ver.step(RECOVERY_REROUTE_PATH2_ACTION)
        self.assertTrue(term)
        self.assertTrue(info_reroute["success"])
        self.assertEqual(info_reroute["path_id"], "PATH2")
        self.assertTrue(info_reroute["sdn_verified"])
        self.assertGreater(info_reroute["sdn_control_time_ms"], 0.0)
        self.assertGreater(info_reroute["transport_delivery_ms"], 0.0)
        self.assertGreaterEqual(info_reroute["end_to_end_latency_ms"], info_reroute["sdn_control_time_ms"])
        self.assertIn("PATH2", verified_sdn.apply_calls)
        self.assertGreater(r_reroute, 5.0)

    def test_5_stop_or_expire_and_reward_penalties(self):
        rc = RewardCalculator()
        self.assertGreater(
            rc.calculate_stop_reward(had_safe_feasible_option=False),
            rc.calculate_stop_reward(had_safe_feasible_option=True),
        )
        res_ok = DeliveryResult(
            message_id="m1",
            protocol="HTTP",
            gateway="PATH1",
            status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
            latency_ms=10.0,
            ack_type=AckType.APPLICATION,
        )
        r_clean = rc.calculate_reward(res_ok, {"deadline_ms": 1000}, duplicate_effect=False)
        r_dup = rc.calculate_reward(res_ok, {"deadline_ms": 1000}, duplicate_effect=True)
        self.assertAlmostEqual(r_clean - r_dup, rc.duplicate_penalty, places=3)

        # Env STOP_OR_EXPIRE when all delivery actions offline terminates cleanly
        reg = _make_registry({f"{p}_{path}": _ScriptedAdapter(p, available=False) for _, (p, path) in ACTION_MAP.items()})
        env = Objective2DeliveryEnv(
            registry=reg,
            sdn_controller=_MockSDNController(),
            offline_dataset=[_trace()],
        )
        _, info = env.reset()
        self.assertEqual(info["action_mask"][RECOVERY_STOP_ACTION], 1)
        _, r_stop, term, _, info_stop = env.step(RECOVERY_STOP_ACTION)
        self.assertTrue(term)
        self.assertEqual(info_stop["action_kind"], "STOP_OR_EXPIRE")
        self.assertEqual(r_stop, -rc.stop_no_safe_option_penalty)

    def test_6_rule_based_fallback_controller(self):
        reg = _make_registry({})
        ff = ActionFeasibilityFilter(reg)
        for p in ("HTTP", "MQTT", "AMQP", "COAP", "OPCUA"):
            ff.update_observed_latency(p, 45.0, "PATH1")
        for p in ("HTTP", "MQTT", "AMQP", "OPCUA"):
            ff.update_observed_latency(p, 25.0, "PATH2")
        ff.update_observed_latency("COAP", 6.0, "PATH2")
        ctrl = RuleBasedFallbackController(feasibility_filter=ff)

        # Initial selection chooses lowest score (COAP_PATH2 = action 8)
        ctrl.reset_episode()
        mask_init = [1] * 10 + [0, 0, 0, 0, 0]
        chosen = ctrl.select_action(
            obs=[0.0] * 40,
            action_mask=mask_init,
            env_state={
                "network_state": {"path1_rtt_ms": 20.0, "path2_rtt_ms": 5.0},
                "sdn_state": {"paths": {"PATH1": {"congestion_cost": 1.0}, "PATH2": {"congestion_cost": 0.0}}},
            },
        )
        self.assertEqual(chosen, 8)

        # Delayed/broker receipt triggers WAIT_FOR_RECEIPT once, then REROUTE_TO_PATH2 next step
        mask_rec = [1] * 15
        act_wait = ctrl.select_action([0.0] * 40, mask_rec, attempt_count=1, last_path_id="PATH1", receipt_status="delayed_or_broker")
        self.assertEqual(act_wait, RECOVERY_WAIT_ACTION)
        act_reroute = ctrl.select_action([0.0] * 40, mask_rec, attempt_count=1, last_path_id="PATH1", receipt_status="delayed_or_broker")
        self.assertEqual(act_reroute, RECOVERY_REROUTE_PATH2_ACTION)

    def test_7_ablation_switches_rq2_rq3_and_sdn_disable(self):
        uncertain_mqtt = _ScriptedAdapter(
            "MQTT",
            status=DeliveryStatus.UNCERTAIN,
            ack_type=AckType.BROKER,
            latency_ms=15.0,
        )
        reg = _make_registry({"MQTT_PATH1": uncertain_mqtt})

        # RQ2 ablation: receipt/history features stay zeroed even after failed/uncertain step
        env_rq2 = Objective2DeliveryEnv(
            registry=reg,
            sdn_controller=_MockSDNController(),
            offline_dataset=[_trace()],
            disable_receipt_features=True,
        )
        env_rq2.reset()
        obs_after, _, _, _, _ = env_rq2.step(1)
        self.assertEqual(len(obs_after), 40)
        self.assertEqual(obs_after[31:40], [0.0] * 9)

        # RQ3 ablation: unmasked allows unsafe duplicate retry & sets duplicate_effect=True
        env_rq3 = Objective2DeliveryEnv(
            registry=reg,
            sdn_controller=_MockSDNController(),
            offline_dataset=[_trace(dedup=False)],
            disable_feasibility_mask=True,
            disable_sdn=True,
        )
        self.assertIsNone(env_rq3.sdn_controller)
        _, info_reset = env_rq3.reset()
        self.assertEqual(info_reset["action_mask"], [1] * 15)
        env_rq3.step(1)  # Broker/uncertain receipt without dedup
        _, r_dup, term, _, info_dup = env_rq3.step(0)  # Re-dispatch unmasked HTTP_PATH1
        self.assertTrue(term)
        self.assertTrue(info_dup["duplicate_effect"])


if __name__ == "__main__":
    unittest.main()
