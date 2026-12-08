"""
Gymnasium-Compatible Reinforcement Learning Environment for Objective 2
Integrates:
  - Live Kafka ingress (city.telemetry.semantic) -> dynamic QoS policy enrichment
  - TP-Link Omada SDN Controller telemetry, path verification, and path switching
  - 40-feature evidence-aware StateEncoder + 15-action Recovery Action Space:
      0..9   : OPTION / SWITCH_TO_OPTION_i (HTTP/MQTT/AMQP/COAP/OPCUA × PATH1/PATH2)
      10     : WAIT_FOR_RECEIPT
      11     : RETRY_SAME_OPTION
      12..13 : REROUTE_TO_PATH1 / REROUTE_TO_PATH2 (SDN controller verified)
      14     : STOP_OR_EXPIRE
  - Receiver capability discovery & deduplication-safe retry gating
  - Separated decision/SDN/transport latency accounting & ablation flags (RQ2, RQ3)
"""

import copy
import json
import os
import random
import time
import uuid
from typing import Any, Dict, List, Optional, Tuple

from action_feasibility_filter import ActionFeasibilityFilter, UNCERTAIN_RECEIPT_STATES
from delivery_result import AckType, DeliveryResult, DeliveryStatus, make_failure_result
from delivery_state_integration import DeliveryStateIntegration
from kafka_adapter import process_kafka_record
from omada_sdn_controller import OmadaSDNController, load_sdn_config
from protocol_registry import (
    ACTION_MAP as _REGISTRY_ACTION_MAP,
    PATH_HOSTS,
    ProtocolRegistry,
    RECOVERY_ACTION_MAP,
    RECOVERY_ACTION_NAMES,
    RECOVERY_REROUTE_PATH1_ACTION,
    RECOVERY_REROUTE_PATH2_ACTION,
    RECOVERY_RETRY_ACTION,
    RECOVERY_STOP_ACTION,
    RECOVERY_WAIT_ACTION,
    create_default_registry,
    option_index_for,
)
from qos_module import load_policies
from reward_calculator import RewardCalculator
from sdn_controller_base import BaseSDNController, SDNControlDecision
from state_encoder import StateEncoder
from state_observer import observe_state


class Objective2DeliveryEnv:
    """
    Bounded Recovery & SDN Multi-Path Adaptive Protocol Bridging Environment.
    """

    ACTION_MAP = _REGISTRY_ACTION_MAP
    RECOVERY_ACTION_MAP = RECOVERY_ACTION_MAP

    def __init__(
        self,
        registry: Optional[ProtocolRegistry] = None,
        sdn_controller: Optional[BaseSDNController] = None,
        sdn_config_path: Optional[str] = None,
        policy_path: Optional[str] = None,
        kafka_bootstrap: Optional[str] = None,
        kafka_topic: str = "city.telemetry.semantic",
        kafka_group_id: Optional[str] = None,
        kafka_auto_offset_reset: str = "latest",
        offline_dataset: Optional[List[Dict[str, Any]]] = None,
        alpha_deadline_bonus: float = 3.0,
        beta_latency_penalty: float = 0.05,
        action_mode: str = "recovery15",
        include_sdn_recovery_features: bool = True,
        disable_receipt_features: bool = False,
        disable_feasibility_mask: bool = False,
        disable_sdn: bool = False,
        wait_interval_ms: float = 150.0,
        use_real_sleep_on_wait: bool = True,
        allow_synthetic_fallback: bool = False,
        strict_live: bool = False,
    ):
        if action_mode not in ("recovery15", "multipath10"):
            raise ValueError(f"Unsupported action_mode '{action_mode}'. Use 'recovery15' or 'multipath10'.")

        if strict_live and (kafka_bootstrap is None or allow_synthetic_fallback):
            raise ValueError(
                "strict_live=True requires a valid kafka_bootstrap and allow_synthetic_fallback=False."
            )

        self.action_mode = action_mode
        self.action_dim = 15 if action_mode == "recovery15" else 10
        self.ACTION_NAMES = (
            list(RECOVERY_ACTION_NAMES)
            if action_mode == "recovery15"
            else [f"{p}_P{int(i >= 5) + 1}" for i, (p, _) in sorted(_REGISTRY_ACTION_MAP.items())]
        )

        self.disable_sdn = disable_sdn
        self.disable_feasibility_mask = disable_feasibility_mask
        self.disable_receipt_features = disable_receipt_features
        self.wait_interval_ms = float(wait_interval_ms)
        self.use_real_sleep_on_wait = bool(use_real_sleep_on_wait)
        self.allow_synthetic_fallback = bool(allow_synthetic_fallback)
        self.strict_live = bool(strict_live)

        sdn_cfg = load_sdn_config(sdn_config_path)
        self.sdn_config = sdn_cfg
        self.path_hosts = {
            pid: {
                "host": pcfg.get("destination_host") or pcfg.get("host"),
                "port": int(pcfg.get("http_port", pcfg.get("port", 18080))),
            }
            for pid, pcfg in (sdn_cfg.get("paths") or {}).items()
            if pcfg.get("destination_host") or pcfg.get("host")
        } or PATH_HOSTS
        # Probe real physical path hosts unless caller injected a custom/mock registry without sdn_config_path
        self._probe_path_endpoints = (
            self.path_hosts if (registry is None or sdn_config_path is not None) else None
        )

        self.registry = registry or create_default_registry(sdn_config=sdn_cfg)
        if disable_sdn:
            self.sdn_controller: Optional[BaseSDNController] = None
        elif sdn_controller is not None:
            self.sdn_controller = sdn_controller
        else:
            self.sdn_controller = OmadaSDNController(config=sdn_cfg)

        if policy_path is None:
            policy_path = os.path.join(os.path.dirname(__file__), "qos_policies.json")
        self.policies = load_policies(policy_path)

        self.encoder = StateEncoder(
            include_sdn_recovery_features=include_sdn_recovery_features,
            disable_receipt_features=disable_receipt_features,
        )
        self.state_dim = self.encoder.num_features
        self.feasibility_filter = ActionFeasibilityFilter(self.registry, wait_interval_ms=self.wait_interval_ms)
        self.reward_calculator = RewardCalculator(
            alpha_deadline_bonus=alpha_deadline_bonus,
            beta_latency_penalty=beta_latency_penalty,
        )
        self.integration = DeliveryStateIntegration()

        self.kafka_bootstrap = kafka_bootstrap
        self.kafka_topic = kafka_topic
        self.kafka_group_id = kafka_group_id or f"objective2-rl-env-{int(time.time() * 1000)}"
        self.kafka_auto_offset_reset = kafka_auto_offset_reset
        self.kafka_consumer = None

        self.offline_dataset = offline_dataset or []
        self.current_trace_index = 0

        # Episode runtime state (all reset per episode in reset())
        self.current_raw: Optional[Dict[str, Any]] = None
        self.current_kafka_record: Optional[Any] = None
        self.current_record_id: Optional[str] = None
        self.current_enriched: Optional[Dict[str, Any]] = None
        self.current_state_dict: Optional[Dict[str, Any]] = None
        self.current_obs: Optional[List[float]] = None
        self.current_mask: Optional[List[int]] = None
        self.current_mask_reasons: Dict[int, str] = {}
        self.last_action_protocol: Optional[str] = None
        self.last_option_idx: Optional[int] = None
        self.last_protocol: Optional[str] = None
        self.last_path_id: Optional[str] = None
        self.last_attempt_perf: Optional[float] = None
        self.last_receipt_status: str = "unknown"
        self.last_est_processed_prob: float = 0.0
        self.last_duplicate_risk: bool = False
        self.attempt_count: int = 0
        self.consecutive_failures: int = 0
        self.episode_elapsed_ms: float = 0.0
        self.episode_delivery_history: Optional[Dict[str, Any]] = None
        self.episode_sdn_telemetry: Dict[str, Any] = {}
        self.supported_protocols_by_path: Dict[str, Optional[List[str]]] = {"PATH1": None, "PATH2": None}
        self.dedup_by_path: Dict[str, bool] = {"PATH1": False, "PATH2": False}
        self.episode_count = 0

        if self.kafka_bootstrap is not None:
            self._init_kafka()

    def _init_kafka(self) -> None:
        try:
            from kafka import KafkaConsumer
            self.kafka_consumer = KafkaConsumer(
                self.kafka_topic,
                bootstrap_servers=[self.kafka_bootstrap],
                group_id=self.kafka_group_id,
                auto_offset_reset=self.kafka_auto_offset_reset,
                enable_auto_commit=False,
                consumer_timeout_ms=5000,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            )
            print(f"[Objective2DeliveryEnv] Connected to Kafka {self.kafka_bootstrap} on '{self.kafka_topic}'")
        except Exception as e:
            print(f"[Objective2DeliveryEnv] Kafka init notice: {e}")
            self.kafka_consumer = None

    def _generate_synthetic_telemetry(self) -> Dict[str, Any]:
        domains = ["oaq_l_03", "wf_test1", "smart_water", "air_quality"]
        domain = random.choice(domains)
        fields = ["CH4", "PM2.5", "flow_rate", "ph_level", "temperature"]
        field = random.choice(fields)
        return {
            "observation_id": f"obs_{int(time.time() * 1000)}_{random.randint(100, 999)}",
            "protocol": "Kafka",
            "domain": domain,
            "field_name": field,
            "field": field,
            "timestamp": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            "value": round(random.uniform(5.0, 95.0), 2),
            "unit": "ppm" if "CH4" in field or "PM" in field else "units",
        }

    def _fetch_next_raw_message(self) -> Dict[str, Any]:
        self.current_kafka_record = None
        self.current_record_id = None
        if self.kafka_consumer is not None:
            max_polls = 15 if self.strict_live else 5
            for _ in range(max_polls):
                try:
                    records = self.kafka_consumer.poll(timeout_ms=2000, max_records=1)
                    for _tp, batch in records.items():
                        if batch:
                            record = batch[0]
                            val = record.value
                            if isinstance(val, dict):
                                self.current_kafka_record = record
                                self.current_record_id = f"{record.topic}:{record.partition}:{record.offset}"
                                obs_id = val.get("observation_id", f"offset_{record.offset}")
                                print(
                                    f"[Objective2Env] -> Consumed LIVE message: {obs_id} "
                                    f"(topic={record.topic}, offset={record.offset})"
                                )
                                return {k: v for k, v in val.items() if not str(k).startswith("_")}
                except Exception as e:
                    print(f"[Objective2Env] Kafka poll exception: {e}")
                    break
            if not self.offline_dataset and not self.allow_synthetic_fallback:
                raise RuntimeError(
                    f"No live Kafka record received from topic '{self.kafka_topic}'. "
                    "Verify Objective 1 producer/broker or pass --allow-synthetic only for offline debug."
                )

        if self.offline_dataset:
            msg = self.offline_dataset[self.current_trace_index % len(self.offline_dataset)]
            self.current_trace_index += 1
            return {k: v for k, v in dict(msg).items() if not str(k).startswith("_")}

        if self.allow_synthetic_fallback and not self.strict_live:
            return self._generate_synthetic_telemetry()

        raise RuntimeError("No telemetry source available (offline_dataset empty and Kafka unavailable).")

    def _probe_protocol_availability(self) -> Dict[str, bool]:
        """Probe adapter availability across all registered paths per base protocol."""
        availability: Dict[str, bool] = {}
        for _, (proto, path) in sorted(self.ACTION_MAP.items()):
            adapter = self.registry.get_adapter(proto, path)
            is_up = bool(adapter and adapter.is_available())
            key = proto.lower()
            availability[key] = availability.get(key, False) or is_up
        return availability

    def _discover_capabilities(self, message: Dict[str, Any]) -> None:
        """Discover per-path deduplication & supported protocols dynamically."""
        canonical = message.get("canonical_message") or {}
        app_req = canonical.get("application_requirements") or {}
        msg_protos = app_req.get("supported_protocols") if isinstance(app_req, dict) else None
        msg_protos_up = [str(p).upper() for p in msg_protos] if isinstance(msg_protos, list) and msg_protos else None
        msg_dedup = bool(
            (app_req.get("idempotency_supported") if isinstance(app_req, dict) else None)
            if isinstance(app_req, dict) and "idempotency_supported" in app_req
            else canonical.get("idempotency_supported", canonical.get("deduplication_supported", False))
        )

        for path_id in ("PATH1", "PATH2"):
            caps = self.registry.discover_endpoint_capabilities(path_id=path_id)
            if caps.get("discovered"):
                self.dedup_by_path[path_id] = bool(caps.get("deduplication_supported", msg_dedup))
                ep_protos = caps.get("protocols") or []
                if msg_protos_up and ep_protos:
                    self.supported_protocols_by_path[path_id] = [
                        p for p in msg_protos_up if p in ep_protos
                    ] or msg_protos_up
                elif msg_protos_up:
                    self.supported_protocols_by_path[path_id] = msg_protos_up
                elif ep_protos:
                    self.supported_protocols_by_path[path_id] = ep_protos
                else:
                    self.supported_protocols_by_path[path_id] = None
            else:
                self.dedup_by_path[path_id] = msg_dedup
                self.supported_protocols_by_path[path_id] = msg_protos_up

    def _observe_and_encode(
        self,
        message: Dict[str, Any],
        qos: Dict[str, Any],
        elapsed_ms: float = 0.0,
        refresh_sdn: bool = False,
    ) -> Tuple[Dict[str, Any], List[float]]:
        endpoints = None
        if self.kafka_bootstrap is None:
            endpoints = []
        elif ":" in self.kafka_bootstrap:
            host, port_str = self.kafka_bootstrap.rsplit(":", 1)
            try:
                endpoints = [{"host": host, "port": int(port_str)}]
            except ValueError:
                endpoints = None

        if self.sdn_controller is not None:
            if refresh_sdn:
                self.episode_sdn_telemetry = self.sdn_controller.refresh_telemetry(force=False)
            else:
                self.episode_sdn_telemetry = {
                    pid: self.sdn_controller.get_path_telemetry(pid)
                    for pid in self.sdn_controller.get_configured_paths()
                }
        else:
            self.episode_sdn_telemetry = {}

        active_sdn_path = self.sdn_controller.active_path_id if self.sdn_controller is not None else self.last_path_id

        raw_state = observe_state(
            message=message,
            delivery_history=self.episode_delivery_history,
            endpoints=endpoints,
            protocol_availability=self._probe_protocol_availability(),
            path_endpoints=self._probe_path_endpoints,
            sdn_telemetry=self.episode_sdn_telemetry,
            active_sdn_path=active_sdn_path,
        )
        # Feed live measured dual-path TCP RTT into Omada congestion scoring
        if self.sdn_controller is not None and hasattr(self.sdn_controller, "update_path_rtts"):
            net_st = raw_state.get("network_state") or {}
            path_rtts = {
                "PATH1": net_st.get("path1_rtt_ms"),
                "PATH2": net_st.get("path2_rtt_ms"),
            }
            self.sdn_controller.update_path_rtts(path_rtts)
            self.episode_sdn_telemetry = {
                pid: self.sdn_controller.get_path_telemetry(pid)
                for pid in self.sdn_controller.get_configured_paths()
            }
            sdn_paths_norm = {
                pid: (snap.to_dict() if hasattr(snap, "to_dict") else dict(snap))
                for pid, snap in self.episode_sdn_telemetry.items()
            }
            raw_state.setdefault("sdn_state", {})["paths"] = sdn_paths_norm
            if "PATH1" in sdn_paths_norm:
                net_st["path1_congestion_cost"] = sdn_paths_norm["PATH1"].get("congestion_cost", 0.0)
            if "PATH2" in sdn_paths_norm:
                net_st["path2_congestion_cost"] = sdn_paths_norm["PATH2"].get("congestion_cost", 0.0)

        raw_state["qos"] = qos
        obs = self.encoder.encode(raw_state, elapsed_ms=elapsed_ms)
        return raw_state, obs

    def _compute_path_availability_and_sdn_verified(
        self,
    ) -> Tuple[Dict[str, bool], Dict[str, bool]]:
        """Derive per-path availability (SDN link_up + adapter liveness) and SDN verification flags."""
        path_avail: Dict[str, bool] = {}
        sdn_verified: Dict[str, bool] = {"PATH1": False, "PATH2": False}

        for pid in ("PATH1", "PATH2"):
            tel = self.episode_sdn_telemetry.get(pid) if self.sdn_controller is not None else None
            sdn_fresh = bool(tel is not None and tel.controller_reachable and not tel.is_stale)
            if self.sdn_controller is not None and sdn_fresh:
                sdn_verified[pid] = bool(self.sdn_controller.can_verify_path_change(pid))
            else:
                sdn_verified[pid] = False

            if sdn_fresh and tel.link_up is False:
                path_avail[pid] = False
                continue

            adapters_on_path = [
                self.registry.get_adapter(proto, pid)
                for _, (proto, path) in sorted(self.ACTION_MAP.items())
                if path == pid
            ]
            adapters_on_path = [a for a in adapters_on_path if a is not None]
            if adapters_on_path:
                path_avail[pid] = any(a.is_available() for a in adapters_on_path)
            else:
                path_avail[pid] = False

        return path_avail, sdn_verified

    def _get_effective_mask_and_reasons(
        self,
        domain: str,
        remaining_deadline_ms: float,
        gateway_state: Dict[str, Any],
        retry_budget: int,
    ) -> Tuple[List[int], Dict[int, str]]:
        path_avail, sdn_verified = self._compute_path_availability_and_sdn_verified()

        retries_used = max(0, self.attempt_count - 1) if self.attempt_count >= 1 else 0
        true_mask, reasons = self.feasibility_filter.build_recovery_action_mask(
            domain=domain,
            remaining_deadline_ms=remaining_deadline_ms,
            gateway_state=gateway_state,
            path_avail=path_avail,
            sdn_reroute_verified=sdn_verified,
            supported_protocols_by_path=self.supported_protocols_by_path,
            attempt_count=self.attempt_count,
            retries_used=retries_used,
            retry_budget=retry_budget,
            last_option_idx=self.last_option_idx,
            last_protocol=self.last_protocol,
            last_path_id=self.last_path_id,
            receipt_status=self.last_receipt_status,
            deduplication_supported_by_path=self.dedup_by_path,
            action_dim=self.action_dim,
        )
        self._true_mask = true_mask
        self.current_mask_reasons = reasons

        if self.disable_feasibility_mask:
            # RQ3 ablation: expose unmasked action list to agent
            return [1] * self.action_dim, reasons
        return true_mask, reasons

    def get_action_mask(
        self,
        domain: str,
        remaining_deadline_ms: float,
        gateway_state: Dict[str, Any],
        retry_budget: int = 2,
    ) -> List[int]:
        mask, _ = self._get_effective_mask_and_reasons(
            domain=domain,
            remaining_deadline_ms=remaining_deadline_ms,
            gateway_state=gateway_state,
            retry_budget=retry_budget,
        )
        return mask

    def reset(
        self,
        seed: Optional[int] = None,
        options: Optional[Dict[str, Any]] = None,
    ) -> Tuple[List[float], Dict[str, Any]]:
        if seed is not None:
            random.seed(seed)

        self.episode_count += 1
        self.attempt_count = 0
        self.consecutive_failures = 0
        self.episode_elapsed_ms = 0.0
        self.last_action_protocol = None
        self.last_option_idx = None
        self.last_protocol = None
        self.last_path_id = None
        self.last_attempt_perf = None
        self.last_receipt_status = "unknown"
        self.last_est_processed_prob = 0.0
        self.last_duplicate_risk = False
        self.episode_delivery_history = None

        raw_msg = self._fetch_next_raw_message()
        self.current_raw = raw_msg

        enriched = process_kafka_record(raw_msg, self.policies, record_id=self.current_record_id)
        message = enriched["enriched_message"]
        self.current_enriched = message

        self._discover_capabilities(message)

        canonical = message.get("canonical_message", {})
        qos = message.get("qos", {})
        domain = canonical.get("domain", "default")
        deadline_ms = float(qos.get("deadline_ms", 2000))
        retry_budget = int(qos.get("retry_budget", 2))

        raw_state, obs = self._observe_and_encode(message, qos, elapsed_ms=0.0, refresh_sdn=True)
        self.current_state_dict = raw_state
        self.current_obs = obs

        gw_state = raw_state.get("gateway_state") or raw_state.get("gateway") or {}
        mask, reasons = self._get_effective_mask_and_reasons(
            domain=domain,
            remaining_deadline_ms=deadline_ms,
            gateway_state=gw_state,
            retry_budget=retry_budget,
        )
        self.current_mask = mask

        info = {
            "message_id": message.get("message_id"),
            "domain": domain,
            "qos": qos,
            "action_mask": mask,
            "excluded_actions": {
                self.ACTION_NAMES[i]: reasons[i]
                for i, m in enumerate(mask)
                if m == 0 and i in reasons
            },
            "feasible_actions": [self.ACTION_NAMES[i] for i, m in enumerate(mask) if m == 1],
            "sdn_telemetry": {k: v.to_dict() for k, v in self.episode_sdn_telemetry.items()},
        }
        return obs, info

    @staticmethod
    def _classify_receipt_state(result: DeliveryResult) -> Tuple[str, float]:
        if result.success and result.ack_type in (AckType.APPLICATION, "APPLICATION"):
            return "confirmed", 1.0
        if result.ack_type in (AckType.BROKER, AckType.TRANSPORT, "BROKER", "TRANSPORT"):
            return "delayed_or_broker", 0.7
        if result.status == DeliveryStatus.FAILED_TIMEOUT:
            return "missing_uncertain", 0.5
        return "negative", 0.0

    def _resolve_reroute_protocol(
        self,
        target_path: str,
        domain: str,
        rem_deadline_ms: float,
        gw_state: Dict[str, Any],
    ) -> Optional[str]:
        candidates: List[str] = []
        if self.last_protocol:
            candidates.append(self.last_protocol.upper())
        for p in self.registry.get_available_protocols():
            if p not in candidates:
                candidates.append(p)

        feasible_protos: List[Tuple[float, str]] = []
        for p in candidates:
            ok, _ = self.feasibility_filter.filter_action(
                candidate_protocol=p,
                domain=domain,
                remaining_deadline_ms=rem_deadline_ms,
                gateway_state=gw_state,
                path_id=target_path,
                supported_protocols=self.supported_protocols_by_path.get(target_path),
                allow_duplicate_risk=self.disable_feasibility_mask,
            )
            if ok:
                # Prefer matching prior protocol if feasible, else fastest empirical latency
                ema = self.feasibility_filter.get_expected_latency(p, target_path)
                priority_bias = -0.1 if (self.last_protocol and p == self.last_protocol.upper()) else ema
                feasible_protos.append((priority_bias, p))

        if not feasible_protos:
            return None
        feasible_protos.sort(key=lambda item: item[0])
        return feasible_protos[0][1]

    def step(
        self,
        action: int,
    ) -> Tuple[List[float], float, bool, bool, Dict[str, Any]]:
        if action < 0 or action >= self.action_dim:
            raise ValueError(f"Invalid action {action}. Must be in [0, {self.action_dim - 1}].")
        if self.current_enriched is None:
            raise RuntimeError("Must call reset() before step().")

        message = self.current_enriched
        msg_id = message.get("message_id", "unknown_msg")
        canonical = message.get("canonical_message", {})
        qos = message.get("qos", {})
        domain = canonical.get("domain", "default")
        deadline_ms = float(qos.get("deadline_ms", 2000))
        retry_budget = int(qos.get("retry_budget", 2))
        rem_deadline_before = max(0.0, deadline_ms - self.episode_elapsed_ms)

        gw_state = (
            self.current_state_dict.get("gateway_state")
            or self.current_state_dict.get("gateway")
            or {}
        ) if self.current_state_dict else {}

        now_perf = time.perf_counter()
        since_last_ms = (
            (now_perf - self.last_attempt_perf) * 1000.0
            if self.last_attempt_perf is not None
            else 0.0
        )

        # Evaluate true safety feasibility (for logging and masked enforcement)
        path_avail, sdn_verified_map = self._compute_path_availability_and_sdn_verified()
        retries_used_before = max(0, self.attempt_count - 1) if self.attempt_count >= 1 else 0
        true_mask, mask_reasons = self.feasibility_filter.build_recovery_action_mask(
            domain=domain,
            remaining_deadline_ms=rem_deadline_before,
            gateway_state=gw_state,
            path_avail=path_avail,
            sdn_reroute_verified=sdn_verified_map,
            supported_protocols_by_path=self.supported_protocols_by_path,
            attempt_count=self.attempt_count,
            retries_used=retries_used_before,
            retry_budget=retry_budget,
            last_option_idx=self.last_option_idx,
            last_protocol=self.last_protocol,
            last_path_id=self.last_path_id,
            receipt_status=self.last_receipt_status,
            deduplication_supported_by_path=self.dedup_by_path,
            action_dim=self.action_dim,
        )

        sdn_control_time_ms = 0.0
        transport_delivery_ms = 0.0
        sdn_decision: Optional[SDNControlDecision] = None
        action_label = self.ACTION_NAMES[action]
        protocol = self.last_protocol or "NONE"
        path_id = self.last_path_id or "NONE"
        duplicate_effect = False
        is_sdn_reroute = False

        # ==================================================================
        # CASE A: STOP_OR_EXPIRE (action 14)
        # ==================================================================
        if self.action_mode == "recovery15" and action == RECOVERY_STOP_ACTION:
            had_viable = any(true_mask[i] == 1 for i in range(RECOVERY_STOP_ACTION))
            reward = self.reward_calculator.calculate_stop_reward(had_safe_feasible_option=had_viable)
            result = make_failure_result(
                protocol=self.last_protocol or "HTTP",
                message_id=msg_id,
                error_message="Stopped by agent recovery policy (STOP_OR_EXPIRE)",
                status=(
                    DeliveryStatus.FAILED_DEADLINE_BREACH
                    if had_viable
                    else DeliveryStatus.FAILED_NO_FEASIBLE_ACTION
                ),
                attempt_count=max(1, self.attempt_count),
            )
            terminated = True
            step_elapsed = 0.0
            self.consecutive_failures += 1

        # ==================================================================
        # CASE B: WAIT_FOR_RECEIPT (action 10)
        # ==================================================================
        elif self.action_mode == "recovery15" and action == RECOVERY_WAIT_ACTION:
            if true_mask[action] == 0 and not self.disable_feasibility_mask:
                result = make_failure_result(
                    protocol=self.last_protocol or "HTTP",
                    message_id=msg_id,
                    error_message=f"Infeasible WAIT_FOR_RECEIPT: {mask_reasons.get(action)}",
                    status=DeliveryStatus.FAILED_NO_FEASIBLE_ACTION,
                    attempt_count=max(1, self.attempt_count),
                )
                reward = -20.0
                terminated = False
                step_elapsed = 0.0
            else:
                wait_ms = min(self.wait_interval_ms, max(1.0, rem_deadline_before * 0.5))
                if self.use_real_sleep_on_wait and wait_ms > 0:
                    time.sleep(wait_ms / 1000.0)
                step_elapsed = round(wait_ms, 3)
                self.episode_elapsed_ms += step_elapsed
                transport_delivery_ms = step_elapsed

                # Check if delayed ACK arrived on pending adapter
                late_ack = None
                if self.last_protocol and self.last_path_id:
                    pending_adapter = self.registry.get_adapter(self.last_protocol, self.last_path_id)
                    if pending_adapter is not None:
                        late_ack = pending_adapter.check_late_ack(msg_id)

                if late_ack and late_ack.get("acknowledged"):
                    self.feasibility_filter.update_observed_latency(
                        self.last_protocol, self.episode_elapsed_ms, path_id=self.last_path_id
                    )
                    result = DeliveryResult(
                        message_id=msg_id,
                        protocol=self.last_protocol,
                        gateway=self.last_path_id,
                        status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
                        latency_ms=round(self.episode_elapsed_ms, 3),
                        ack_type=AckType.APPLICATION,
                        retry_count=max(0, self.attempt_count - 1),
                        details={"late_ack_collected_during_wait": True, "receiver_ack_id": late_ack.get("ack_id")},
                    )
                    reward = self.reward_calculator.calculate_wait_reward(
                        confirmed_during_wait=True,
                        qos_profile=qos,
                        waited_ms=step_elapsed,
                        total_elapsed_ms=self.episode_elapsed_ms,
                    )
                    self.consecutive_failures = 0
                    self.last_receipt_status = "confirmed"
                    self.last_est_processed_prob = 1.0
                    terminated = True
                else:
                    result = DeliveryResult(
                        message_id=msg_id,
                        protocol=self.last_protocol or "HTTP",
                        gateway=self.last_path_id or "PATH1",
                        status=DeliveryStatus.UNCERTAIN,
                        latency_ms=step_elapsed,
                        ack_type=AckType.NONE,
                        error_code="WAIT_FOR_RECEIPT: no delayed ACK arrived",
                        retry_count=max(0, self.attempt_count - 1),
                    )
                    reward = self.reward_calculator.calculate_wait_reward(
                        confirmed_during_wait=False,
                        qos_profile=qos,
                        waited_ms=step_elapsed,
                        total_elapsed_ms=self.episode_elapsed_ms,
                    )
                    terminated = False

        # ==================================================================
        # CASE C: Delivery / RETRY_SAME_OPTION / REROUTE_TO_PATH_j
        # ==================================================================
        else:
            is_reroute = self.action_mode == "recovery15" and action in (
                RECOVERY_REROUTE_PATH1_ACTION,
                RECOVERY_REROUTE_PATH2_ACTION,
            )
            is_retry_same = self.action_mode == "recovery15" and action == RECOVERY_RETRY_ACTION

            if is_reroute:
                is_sdn_reroute = True
                path_id = "PATH1" if action == RECOVERY_REROUTE_PATH1_ACTION else "PATH2"
                resolved_proto = self._resolve_reroute_protocol(path_id, domain, rem_deadline_before, gw_state)
                protocol = resolved_proto or (self.last_protocol or "HTTP")
                resolved_opt = option_index_for(protocol, path_id)
                action_label = f"REROUTE_{protocol}_{path_id}"
            elif is_retry_same:
                protocol = self.last_protocol or "HTTP"
                path_id = self.last_path_id or "PATH1"
                resolved_opt = self.last_option_idx
                action_label = f"RETRY_{protocol}_{path_id}"
            else:
                protocol, path_id = self.ACTION_MAP[action]
                resolved_opt = action
                action_label = f"{protocol}_{path_id}"

            self.attempt_count += 1
            current_attempt = self.attempt_count
            attempt_id = f"{msg_id}:att_{current_attempt}_{uuid.uuid4().hex[:6]}"
            self.last_attempt_perf = now_perf

            was_switch = (
                self.last_action_protocol is not None
                and not is_retry_same
                and self.last_action_protocol != f"{protocol}_{path_id}"
            )
            self.last_action_protocol = f"{protocol}_{path_id}"

            # Enforce feasibility gate unless disabled for RQ3 ablation
            blocked_by_mask = (true_mask[action] == 0) and (not self.disable_feasibility_mask)
            if blocked_by_mask:
                reason = mask_reasons.get(action, "Action infeasible under safety constraints")
                result = make_failure_result(
                    protocol=protocol,
                    message_id=msg_id,
                    error_message=f"Infeasible action executed: {reason}",
                    status=DeliveryStatus.FAILED_NO_FEASIBLE_ACTION,
                    attempt_count=current_attempt,
                )
                reward = -20.0
                step_elapsed = 0.0
                self.consecutive_failures += 1
                self.last_receipt_status = "negative"
                self.last_est_processed_prob = 0.0
            else:
                # SDN Controller verification & active route enforcement
                sdn_ok = True
                if self.sdn_controller is not None:
                    sdn_configured = bool(getattr(self.sdn_controller, "is_configured", True))
                    is_active_sdn = (
                        not bool(getattr(self.sdn_controller, "read_only", True))
                        and (sdn_configured or self.strict_live)
                    )
                    path_changed = (
                        self.sdn_controller.active_path_id != path_id
                        or (self.last_path_id is not None and self.last_path_id != path_id)
                    )
                    sdn_decision = self.sdn_controller.apply_and_verify_path(
                        path_id,
                        force_verify=bool(is_reroute or (is_active_sdn and path_changed)),
                    )
                    sdn_control_time_ms = sdn_decision.control_latency_ms
                    if not sdn_decision.verified and (is_reroute or is_active_sdn):
                        sdn_ok = False

                if not sdn_ok:
                    result = make_failure_result(
                        protocol=protocol,
                        message_id=msg_id,
                        error_message=f"SDN controller failed to verify path change to {path_id}",
                        status=DeliveryStatus.FAILED_CONNECTION,
                        attempt_count=current_attempt,
                        gateway=path_id,
                    )
                    reward = -25.0
                    step_elapsed = sdn_control_time_ms
                    self.consecutive_failures += 1
                    self.last_receipt_status = "negative"
                    self.last_est_processed_prob = 0.0
                else:
                    attempt_event = "SEND_ATTEMPT" if current_attempt == 1 else "RETRY_ATTEMPT"
                    try:
                        self.integration.collector.record_event(
                            message_id=msg_id,
                            event_type=attempt_event,
                            metadata={"transport": protocol, "path_id": path_id, "attempt_id": attempt_id},
                        )
                    except Exception:
                        pass

                    attempt_start = time.perf_counter()
                    adapter = self.registry.get_adapter(protocol, path_id)
                    if adapter is None:
                        result = make_failure_result(
                            protocol=protocol,
                            message_id=msg_id,
                            error_message=f"No adapter registered for {protocol} on {path_id}",
                            status=DeliveryStatus.FAILED_CONNECTION,
                            attempt_count=current_attempt,
                            latency_ms=0.0,
                        )
                    else:
                        attempt_msg = copy.deepcopy(message)
                        attempt_msg["attempt_id"] = attempt_id
                        attempt_msg["delivery_runtime"] = {
                            "attempt_count": current_attempt,
                            "attempt_id": attempt_id,
                            "path_id": path_id,
                        }
                        rem_after_sdn_ms = max(0.0, rem_deadline_before - sdn_control_time_ms)
                        retries_left = max(0, retry_budget - retries_used_before)
                        if rem_after_sdn_ms > 0.0:
                            share = 0.40 if retries_left > 0 else 0.90
                            cap_s = 2.0 if retries_left > 0 else 5.0
                            budget_cap_s = (rem_after_sdn_ms * share) / 1000.0
                            attempt_timeout_s = round(
                                min(rem_after_sdn_ms / 1000.0, max(0.4, min(cap_s, budget_cap_s))),
                                3,
                            )
                        else:
                            attempt_timeout_s = 0.4

                        result = adapter.deliver(
                            message=attempt_msg,
                            qos_profile=qos,
                            attempt_count=current_attempt,
                            timeout_override_s=attempt_timeout_s,
                        )

                    attempt_wall_ms = (time.perf_counter() - attempt_start) * 1000.0
                    transport_delivery_ms = (
                        float(result.latency_ms)
                        if (result.latency_ms is not None and result.latency_ms < 9000.0)
                        else round(attempt_wall_ms, 3)
                    )
                    step_elapsed = transport_delivery_ms + sdn_control_time_ms

                    # Detect harmful duplicate execution when re-attempting uncertain delivery without dedup
                    was_uncertain = self.last_receipt_status in UNCERTAIN_RECEIPT_STATES
                    dup_ack = bool((result.details or {}).get("duplicate_detected", False))
                    if current_attempt > 1 and was_uncertain and result.success:
                        if not self.dedup_by_path.get(path_id, False) and not dup_ack:
                            duplicate_effect = True

                    # Update real EMA latency on confirmed ACKs and penalize stalled options on timeout/failure
                    if result.success and result.latency_ms is not None and result.latency_ms > 0:
                        self.feasibility_filter.update_observed_latency(
                            protocol, result.latency_ms, path_id=path_id, update_global_fallback=True
                        )
                    elif (
                        not result.success
                        and result.status in (DeliveryStatus.FAILED_TIMEOUT, DeliveryStatus.FAILED_CONNECTION)
                        and transport_delivery_ms > 0
                    ):
                        self.feasibility_filter.update_observed_latency(
                            protocol, transport_delivery_ms, path_id=path_id, update_global_fallback=False
                        )

                    # Live Omada SDN congestion cost
                    sdn_tel = self.episode_sdn_telemetry.get(path_id)
                    congestion_cost = float(getattr(sdn_tel, "congestion_cost", 0.0) or 0.0)

                    reward = self.reward_calculator.calculate_reward(
                        result=result,
                        qos_profile=qos,
                        is_protocol_switch=was_switch,
                        congestion_cost=congestion_cost,
                        duplicate_effect=duplicate_effect,
                        is_sdn_reroute=is_sdn_reroute,
                        total_elapsed_ms=self.episode_elapsed_ms + step_elapsed,
                    )

                    self.last_receipt_status, self.last_est_processed_prob = self._classify_receipt_state(result)
                    self.last_duplicate_risk = (
                        self.last_receipt_status in UNCERTAIN_RECEIPT_STATES
                        and not self.dedup_by_path.get(path_id, False)
                    )
                    self.last_option_idx = resolved_opt
                    self.last_protocol = protocol
                    self.last_path_id = path_id

                    if result.success:
                        self.consecutive_failures = 0
                    else:
                        self.consecutive_failures += 1

                    try:
                        self.integration.record_delivery_event(
                            message=message,
                            message_id=msg_id,
                            event_type="ACK_RECEIVED" if result.success else "DELIVERY_FAILED",
                            error=None if result.success else result.error_code,
                            metadata={
                                "transport": protocol,
                                "path_id": path_id,
                                "attempt_id": attempt_id,
                                "delivery_result": result.to_dict(),
                                "reward": reward,
                            },
                        )
                    except Exception:
                        pass

            self.episode_elapsed_ms += step_elapsed
            terminated = False

        rem_deadline = max(0.0, deadline_ms - self.episode_elapsed_ms)

        self.episode_delivery_history = {
            "attempt_count": self.attempt_count,
            "consecutive_failures": self.consecutive_failures,
            "acknowledged": result.success,
            "latency_ms": result.latency_ms,
            "error": result.error_code,
            "receipt_status": self.last_receipt_status,
            "last_protocol": self.last_protocol,
            "last_path_id": self.last_path_id,
            "last_option_idx": self.last_option_idx,
            "time_since_last_attempt_ms": round(since_last_ms, 3),
            "estimated_processed_prob": self.last_est_processed_prob,
            "deduplication_supported": self.dedup_by_path.get(path_id, False),
            "duplicate_risk": self.last_duplicate_risk,
        }
        message["delivery_runtime"] = {
            "attempt_count": self.attempt_count,
            "acknowledgement_status": "ACKNOWLEDGED" if result.success else "NOT_ACKNOWLEDGED",
        }

        next_raw_state, next_obs = self._observe_and_encode(
            message, qos, elapsed_ms=self.episode_elapsed_ms, refresh_sdn=False
        )
        self.current_state_dict = next_raw_state
        self.current_obs = next_obs
        next_gw_state = next_raw_state.get("gateway_state") or next_raw_state.get("gateway") or {}
        next_mask, next_reasons = self._get_effective_mask_and_reasons(
            domain=domain,
            remaining_deadline_ms=rem_deadline,
            gateway_state=next_gw_state,
            retry_budget=retry_budget,
        )
        self.current_mask = next_mask

        retries_used = max(0, self.attempt_count - 1)
        if not terminated:
            if self.action_mode == "multipath10":
                terminated = bool(
                    result.success
                    or retries_used >= retry_budget
                    or rem_deadline <= 0.0
                    or sum(next_mask) == 0
                )
            else:
                # Wait action does not terminate if deadline remains; STOP_OR_EXPIRE terminates explicitly;
                # if retries exhausted or deadline expired or no feasible delivery/wait actions remain, terminate
                has_non_stop_action = any(next_mask[i] == 1 for i in range(RECOVERY_STOP_ACTION))
                terminated = bool(
                    result.success
                    or rem_deadline <= 0.0
                    or (retries_used >= retry_budget and next_mask[RECOVERY_WAIT_ACTION] == 0)
                    or not has_non_stop_action
                )

        truncated = False

        if terminated and self.current_kafka_record is not None and self.kafka_consumer is not None:
            try:
                self.kafka_consumer.commit()
            except Exception:
                pass

        info = {
            "result": result.to_dict(),
            "action_kind": RECOVERY_ACTION_MAP.get(action, {}).get("kind", "OPTION"),
            "protocol": protocol,
            "path_id": path_id,
            "action_label": action_label,
            "action_mask": next_mask,
            "excluded_actions": {
                self.ACTION_NAMES[i]: next_reasons[i]
                for i, m in enumerate(next_mask)
                if m == 0 and i in next_reasons
            },
            "latency_ms": result.latency_ms,
            "transport_delivery_ms": round(transport_delivery_ms, 3),
            "sdn_control_time_ms": round(sdn_control_time_ms, 3),
            "end_to_end_latency_ms": round(self.episode_elapsed_ms, 3),
            "attempt_count": self.attempt_count,
            "remaining_deadline_ms": round(rem_deadline, 3),
            "success": result.success,
            "ack_type": result.ack_type,
            "duplicate_effect": duplicate_effect,
            "sdn_verified": sdn_decision.verified if sdn_decision else False,
            "sdn_action_taken": sdn_decision.action_taken if sdn_decision else None,
            "reward": reward,
        }
        return next_obs, reward, terminated, truncated, info
