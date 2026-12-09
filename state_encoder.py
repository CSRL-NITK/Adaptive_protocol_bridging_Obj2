"""
State Encoder for Objective 2: DDQN 33-Feature Evidence-Aware Representation.
Transforms structured dictionary observations from StateObserver + Omada SDN
Controller into a normalized numerical vector in [0.0, 1.0].

Feature groups:
  0..14  : Message, QoS, gateway CPU/mem/protocols, network health & remaining deadline
  15..16 : Physical path TCP probe RTTs (path1_rtt_norm, path2_rtt_norm)
  17..23 : Omada SDN control-plane state (connected, freshness, path load & loss, active path)
  24..32 : Recovery receipt & uncertainty evidence (retry budget rem, elapsed since last attempt,
           receipt status flags, estimated processed probability, duplicate risk, last option, dedup)
"""

from typing import Any, Dict, List


class StateEncoder:
    FEATURE_NAMES = [
        "message_size_norm",           # 0
        "priority_norm",               # 1
        "deadline_norm",               # 2
        "min_reliability",             # 3
        "gateway_cpu_norm",            # 4
        "gateway_mem_norm",            # 5
        "http_avail",                  # 6
        "mqtt_avail",                  # 7
        "amqp_avail",                  # 8
        "coap_avail",                  # 9
        "opcua_avail",                 # 10
        "network_latency_norm",        # 11
        "packet_loss",                 # 12
        "network_failure",             # 13
        "remaining_deadline_ratio",    # 14
        "path1_rtt_norm",              # 15
        "path2_rtt_norm",              # 16
        # --- Phase 2b: Omada SDN Control & Telemetry Features (17..23) ---
        "sdn_controller_connected",    # 17
        "sdn_telemetry_fresh",         # 18
        "path1_sdn_load_norm",         # 19
        "path2_sdn_load_norm",         # 20
        "path1_sdn_loss",              # 21
        "path2_sdn_loss",              # 22
        "active_sdn_path_code",        # 23
        # --- Phase 2b: Recovery Receipt & Uncertainty Evidence Features (24..32) ---
        "retry_budget_remaining_norm", # 24
        "time_since_last_attempt_norm",# 25
        "receipt_negative",            # 26
        "receipt_broker_or_delayed",   # 27
        "receipt_missing_uncertain",   # 28
        "estimated_processed_prob",    # 29
        "duplicate_risk_active",       # 30
        "last_option_idx_norm",        # 31
        "deduplication_supported",     # 32
    ]

    def __init__(
        self,
        include_sdn_recovery_features: bool = True,
        disable_receipt_features: bool = False,
    ):
        self.include_sdn_recovery_features = include_sdn_recovery_features
        self.disable_receipt_features = disable_receipt_features
        self.num_features = len(self.FEATURE_NAMES) if include_sdn_recovery_features else 17

    @staticmethod
    def _safe_float(value: Any, default: float) -> float:
        if value is None or isinstance(value, bool):
            return default
        try:
            return float(value)
        except (TypeError, ValueError):
            return default

    def encode(self, state_dict: Dict[str, Any], elapsed_ms: float = 0.0) -> List[float]:
        """Convert state observation dictionary into a normalized float vector in [0.0, 1.0]."""
        msg = state_dict.get("message") or state_dict.get("message_state") or {}
        qos = state_dict.get("qos") or {}
        gw = state_dict.get("gateway") or state_dict.get("gateway_state") or {}
        net = state_dict.get("network") or state_dict.get("network_state") or {}
        sdn = state_dict.get("sdn_state") or {}
        deliv = state_dict.get("delivery") or state_dict.get("delivery_state") or {}
        fail = state_dict.get("failure") or state_dict.get("failure_state") or {}

        # 0. Message size normalized (0 to 5000 bytes)
        size_bytes = self._safe_float(
            msg.get("data_size_bytes", msg.get("payload_size_bytes")), 0.0
        )
        f0_size = min(1.0, max(0.0, size_bytes / 5000.0))

        # 1. Priority normalized: 1 (highest) -> 1.0, 4 (lowest) -> 0.25
        prio = self._safe_float(qos.get("priority", msg.get("priority")), 3.0)
        f1_prio = max(0.0, min(1.0, (5.0 - prio) / 4.0))

        # 2. Deadline normalized (0 to 5000 ms)
        deadline = self._safe_float(qos.get("deadline_ms", msg.get("deadline_ms")), 2000.0)
        f2_deadline = min(1.0, max(0.0, deadline / 5000.0))

        # 3. Minimum reliability target
        f3_rel = min(1.0, max(0.0, self._safe_float(
            qos.get("reliability", qos.get("min_reliability", msg.get("min_reliability"))),
            0.95,
        )))

        # 4. Gateway CPU utilization (0 to 100%)
        raw_cpu = gw.get("cpu_percent")
        if raw_cpu is None and isinstance(gw.get("cpu"), dict):
            raw_cpu = gw["cpu"].get("cpu_usage_percent")
        f4_cpu = min(1.0, max(0.0, self._safe_float(raw_cpu, 0.0) / 100.0))

        # 5. Gateway Memory utilization (0 to 100%)
        raw_mem = gw.get("memory_percent")
        if raw_mem is None and isinstance(gw.get("memory"), dict):
            raw_mem = gw["memory"].get("memory_usage_percent")
        f5_mem = min(1.0, max(0.0, self._safe_float(raw_mem, 0.0) / 100.0))

        # 6-10. Target protocol availability flags
        f6_http = 1.0 if gw.get("http_available", False) else 0.0
        f7_mqtt = 1.0 if gw.get("mqtt_available", False) else 0.0
        f8_amqp = 1.0 if gw.get("amqp_available", False) else 0.0
        f9_coap = 1.0 if gw.get("coap_available", False) else 0.0
        f10_opcua = 1.0 if gw.get("opcua_available", False) else 0.0

        # 11. Network latency normalized (0 to 200 ms)
        raw_rtt = (
            net.get("measured_rtt_ms")
            if net.get("measured_rtt_ms") is not None
            else (
                net.get("path_latency_ms")
                if net.get("path_latency_ms") is not None
                else net.get("probe_rtt_ms")
            )
        )
        rtt = self._safe_float(raw_rtt, 200.0)
        f11_lat = min(1.0, max(0.0, rtt / 200.0))

        # 12. Packet loss rate (ICMP or SDN measured loss)
        raw_loss = net.get("estimated_loss_rate")
        if raw_loss is None and net.get("packet_loss_percent") is not None:
            raw_loss = self._safe_float(net.get("packet_loss_percent"), 0.0) / 100.0
        if raw_loss is None:
            sdn_losses = [
                v for v in (net.get("path1_sdn_loss"), net.get("path2_sdn_loss")) if v is not None
            ]
            if sdn_losses:
                raw_loss = min(sdn_losses)
        f12_loss = min(1.0, max(0.0, self._safe_float(raw_loss, 0.0)))

        # 13. Network failure flag
        is_conn = net.get("is_connected")
        if is_conn is None and isinstance(gw.get("kafka_endpoint"), dict):
            reachable = gw["kafka_endpoint"].get("reachable")
            if reachable is not None:
                is_conn = bool(reachable)
        f13_net_fail = 0.0 if (True if is_conn is None else bool(is_conn)) else 1.0

        # 14. Remaining deadline ratio
        rem_ms = max(0.0, deadline - elapsed_ms)
        f14_rem_deadline = min(1.0, max(0.0, rem_ms / max(1.0, deadline)))

        # 15-16. Path 1 & Path 2 RTT normalized (unmeasured treated conservatively as 1.0 / 200ms)
        p1_raw = net.get("path1_rtt_ms", net.get("path1_tcp_latency_ms"))
        p2_raw = net.get("path2_rtt_ms", net.get("path2_tcp_latency_ms"))
        path1_rtt = self._safe_float(p1_raw, 200.0)
        path2_rtt = self._safe_float(p2_raw, 200.0)
        f15_p1_rtt = min(1.0, max(0.0, path1_rtt / 200.0))
        f16_p2_rtt = min(1.0, max(0.0, path2_rtt / 200.0))

        base_vec = [
            f0_size, f1_prio, f2_deadline, f3_rel, f4_cpu, f5_mem,
            f6_http, f7_mqtt, f8_amqp, f9_coap, f10_opcua,
            f11_lat, f12_loss, f13_net_fail, f14_rem_deadline,
            f15_p1_rtt, f16_p2_rtt,
        ]

        if not self.include_sdn_recovery_features:
            return [round(float(v), 5) for v in base_vec]

        # --- Phase 2b: Omada SDN Control & Telemetry (24..30) ---
        sdn_conn = 1.0 if sdn.get("controller_connected", False) else 0.0
        sdn_fresh = 1.0 if sdn.get("telemetry_fresh", False) else 0.0
        # 0.5 indicates unknown load when SDN telemetry is unmeasured/stale (not 0.0)
        p1_load = min(1.0, max(0.0, self._safe_float(net.get("path1_sdn_load"), 0.5)))
        p2_load = min(1.0, max(0.0, self._safe_float(net.get("path2_sdn_load"), 0.5)))
        p1_loss = min(1.0, max(0.0, self._safe_float(net.get("path1_sdn_loss"), 0.5 if not sdn_fresh else 0.0)))
        p2_loss = min(1.0, max(0.0, self._safe_float(net.get("path2_sdn_loss"), 0.5 if not sdn_fresh else 0.0)))

        active_path = str(sdn.get("active_path_id") or "").upper()
        if active_path == "PATH1":
            active_code = 0.5
        elif active_path == "PATH2":
            active_code = 1.0
        else:
            active_code = 0.0

        sdn_vec = [sdn_conn, sdn_fresh, p1_load, p2_load, p1_loss, p2_loss, active_code]

        # --- Phase 2b: Receipt Evidence & Safety Uncertainty (24..32) ---
        if self.disable_receipt_features:
            # RQ2 ablation: zero out receipt-history & uncertainty features cleanly
            receipt_vec = [0.0] * 9
        else:
            retry_budget = max(1.0, self._safe_float(qos.get("retry_budget", fail.get("retry_budget")), 2.0))
            retry_rem = self._safe_float(fail.get("retry_budget_remaining"), retry_budget)
            f31_retry_rem = min(1.0, max(0.0, retry_rem / retry_budget))

            since_last_ms = self._safe_float(deliv.get("time_since_last_attempt_ms"), 0.0)
            f32_since_last = min(1.0, max(0.0, since_last_ms / max(1.0, deadline)))

            r_status = str(deliv.get("receipt_status") or "").lower()
            f33_neg = 1.0 if r_status in ("negative", "failed", "not_acknowledged_error") else 0.0
            f34_broker = 1.0 if r_status in ("delayed", "broker", "delayed_or_broker") else 0.0
            f35_missing = 1.0 if r_status in ("missing", "uncertain", "missing_uncertain", "pending") else 0.0

            f36_est_proc = min(1.0, max(0.0, self._safe_float(deliv.get("estimated_processed_prob"), 0.0)))
            f37_dup_risk = 1.0 if deliv.get("duplicate_risk", False) else 0.0

            last_opt = deliv.get("last_option_idx")
            if last_opt is None:
                f38_last_opt = 0.0
            else:
                f38_last_opt = min(1.0, max(0.0, (float(last_opt) + 1.0) / 10.0))

            f39_dedup = 1.0 if deliv.get("deduplication_supported", False) else 0.0

            receipt_vec = [
                f31_retry_rem,
                f32_since_last,
                f33_neg,
                f34_broker,
                f35_missing,
                f36_est_proc,
                f37_dup_risk,
                f38_last_opt,
                f39_dedup,
            ]

        return [round(float(v), 5) for v in (base_vec + sdn_vec + receipt_vec)]


if __name__ == "__main__":
    from state_observer import observe_state, get_default_sample_message
    encoder = StateEncoder()
    sample_msg = get_default_sample_message(domain="wf_test1", field="valve_1", value=1.0)
    raw_st = observe_state(message=sample_msg)
    vec = encoder.encode(raw_st)
    print(f"Generated {len(vec)}-Feature Vector:")
    for name, val in zip(encoder.FEATURE_NAMES, vec):
        print(f"  {name:30s}: {val}")
