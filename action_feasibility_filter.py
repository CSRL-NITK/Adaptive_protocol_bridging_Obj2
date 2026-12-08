"""
Action Feasibility Filter for Objective 2: Safe DDQN Recovery & SDN Control
Restricts candidate protocol-path options and explicit recovery actions
(WAIT_FOR_RECEIPT, RETRY_SAME_OPTION, SWITCH_TO_OPTION_i, REROUTE_TO_PATH_j,
STOP_OR_EXPIRE) using live adapter probes, Omada SDN verification, dynamic
empirical latency EMAs, residual deadline, retry budget, and duplicate safety.
"""

from typing import Any, Dict, List, Optional, Tuple

from protocol_registry import (
    ACTION_MAP,
    RECOVERY_ACTION_MAP,
    RECOVERY_REROUTE_PATH1_ACTION,
    RECOVERY_REROUTE_PATH2_ACTION,
    RECOVERY_RETRY_ACTION,
    RECOVERY_STOP_ACTION,
    RECOVERY_WAIT_ACTION,
    ProtocolRegistry,
)


UNCERTAIN_RECEIPT_STATES = {
    "missing",
    "delayed",
    "pending",
    "missing_uncertain",
    "delayed_or_broker",
    "broker",
}


class ActionFeasibilityFilter:
    def __init__(
        self,
        registry: ProtocolRegistry,
        wait_interval_ms: float = 150.0,
    ):
        self.registry = registry
        self.wait_interval_ms = float(wait_interval_ms)
        # Empirical physical transit latency EMAs keyed dynamically by (protocol, path_id)
        self.empirical_latencies: Dict[Tuple[str, str], float] = {}
        self.protocol_latencies: Dict[str, float] = {}

    def update_observed_latency(
        self,
        protocol: str,
        observed_latency_ms: float,
        path_id: str = "PATH1",
        update_global_fallback: bool = True,
    ) -> None:
        """Dynamically update physical transit latency profile from real ACKs/timeouts via EMA."""
        if observed_latency_ms is None or observed_latency_ms <= 0:
            return
        proto_upper = protocol.upper()
        path_upper = path_id.upper()
        key = (proto_upper, path_upper)

        if key not in self.empirical_latencies:
            self.empirical_latencies[key] = float(observed_latency_ms)
        else:
            self.empirical_latencies[key] = round(
                0.8 * self.empirical_latencies[key] + 0.2 * float(observed_latency_ms),
                3,
            )

        if update_global_fallback:
            if proto_upper not in self.protocol_latencies:
                self.protocol_latencies[proto_upper] = float(observed_latency_ms)
            else:
                self.protocol_latencies[proto_upper] = round(
                    0.8 * self.protocol_latencies[proto_upper] + 0.2 * float(observed_latency_ms),
                    3,
                )

    def get_expected_latency(self, protocol: str, path_id: str = "PATH1") -> float:
        """Return dynamically observed latency EMA for (protocol, path_id), else 0.0."""
        key = (protocol.upper(), path_id.upper())
        if key in self.empirical_latencies:
            return self.empirical_latencies[key]
        return self.protocol_latencies.get(protocol.upper(), 0.0)

    def filter_action(
        self,
        candidate_protocol: str,
        domain: str,
        remaining_deadline_ms: float,
        gateway_state: Dict[str, Any],
        path_id: str = "PATH1",
        supported_protocols: Optional[List[str]] = None,
        path_available: Optional[bool] = None,
        duplicate_risk_active: bool = False,
        allow_duplicate_risk: bool = False,
    ) -> Tuple[bool, str]:
        """
        Evaluate whether dispatching ``candidate_protocol`` on ``path_id`` is feasible.
        """
        proto_upper = candidate_protocol.upper()
        path_upper = path_id.upper()

        # 1. Path reachability gate (if observed)
        if path_available is False:
            return False, f"SDN path {path_upper} is offline/unreachable"

        # 2. Check registered adapter for this specific path
        adapter = self.registry.get_adapter(proto_upper, path_upper)
        if adapter is None:
            return False, f"Protocol '{proto_upper}' has no registered delivery adapter for {path_upper}"

        # 3. Domain / target protocol compatibility (dynamic metadata/health first, else registry)
        allowed_protos = supported_protocols or self.registry.get_target_supported_protocols(domain)
        if allowed_protos and proto_upper not in [p.upper() for p in allowed_protos]:
            return False, f"Domain '{domain}' destination does not support '{proto_upper}' (supported: {allowed_protos})"

        # 4. Duplicate-effect safety constraint
        if duplicate_risk_active and not allow_duplicate_risk:
            return False, "Unsafe duplicate risk: prior attempt uncertain and deduplication unconfirmed"

        # 5. Live adapter/endpoint reachability probe
        if not adapter.is_available():
            return False, f"Target gateway for '{proto_upper}' on {path_upper} ({adapter.host}:{adapter.port}) is offline/unreachable"

        # 6. Dynamic residual deadline check against real empirical transit latency
        if remaining_deadline_ms <= 0.0:
            return False, f"Deadline already expired (remaining={remaining_deadline_ms:.1f}ms)"
        min_lat = self.get_expected_latency(proto_upper, path_upper)
        if min_lat > 0.0 and remaining_deadline_ms < min_lat:
            return False, (
                f"Insufficient residual deadline ({remaining_deadline_ms:.1f}ms < empirical EMA {min_lat:.1f}ms) "
                f"for '{proto_upper}' on {path_upper}"
            )

        return True, "FEASIBLE"

    def get_feasible_protocols(
        self,
        domain: str,
        remaining_deadline_ms: float,
        gateway_state: Dict[str, Any],
        path_id: str = "PATH1",
        supported_protocols: Optional[List[str]] = None,
    ) -> List[str]:
        """Return all feasible base protocols for ``path_id`` in the current state."""
        feasible: List[str] = []
        for proto in self.registry.get_available_protocols():
            ok, _ = self.filter_action(
                proto,
                domain,
                remaining_deadline_ms,
                gateway_state,
                path_id=path_id,
                supported_protocols=supported_protocols,
            )
            if ok:
                feasible.append(proto)
        return feasible

    def build_recovery_action_mask(
        self,
        domain: str,
        remaining_deadline_ms: float,
        gateway_state: Dict[str, Any],
        path_avail: Dict[str, bool],
        sdn_reroute_verified: Optional[Dict[str, bool]] = None,
        supported_protocols_by_path: Optional[Dict[str, Optional[List[str]]]] = None,
        attempt_count: int = 0,
        retries_used: int = 0,
        retry_budget: int = 2,
        last_option_idx: Optional[int] = None,
        last_protocol: Optional[str] = None,
        last_path_id: Optional[str] = None,
        receipt_status: str = "unknown",
        deduplication_supported_by_path: Optional[Dict[str, bool]] = None,
        allow_duplicate_risk: bool = False,
        action_dim: int = 15,
    ) -> Tuple[List[int], Dict[int, str]]:
        """
        Compute feasibility mask and structured exclusion log for all actions:
          - 0..9:  OPTION / SWITCH_TO_OPTION_i (HTTP/MQTT/AMQP/COAP/OPCUA × PATH1/PATH2)
          - 10:    WAIT_FOR_RECEIPT
          - 11:    RETRY_SAME_OPTION
          - 12..13: REROUTE_TO_PATH1 / REROUTE_TO_PATH2 (SDN controller verified)
          - 14:    STOP_OR_EXPIRE
        """
        mask: List[int] = [0] * action_dim
        reasons: Dict[int, str] = {}
        sdn_verified = sdn_reroute_verified or {}
        supp_map = supported_protocols_by_path or {}
        dedup_map = deduplication_supported_by_path or {}
        r_stat = str(receipt_status or "unknown").lower()
        in_recovery = attempt_count >= 1
        budget_exhausted = in_recovery and (retries_used >= retry_budget)

        # Helper for duplicate risk on a target path
        def _is_dup_risk(target_path: str) -> bool:
            if not in_recovery:
                return False
            if r_stat not in UNCERTAIN_RECEIPT_STATES:
                return False
            return not bool(dedup_map.get(target_path, False))

        # 1. Delivery / SWITCH_TO_OPTION_i (0..9)
        for idx in range(min(10, action_dim)):
            proto, path = ACTION_MAP[idx]
            if budget_exhausted:
                mask[idx] = 0
                reasons[idx] = f"Retry budget exhausted ({retries_used}/{retry_budget})"
                continue
            if in_recovery and last_option_idx is not None and idx == last_option_idx:
                mask[idx] = 0
                reasons[idx] = "Current option uses RETRY_SAME_OPTION (action 11)"
                continue

            ok, reason = self.filter_action(
                candidate_protocol=proto,
                domain=domain,
                remaining_deadline_ms=remaining_deadline_ms,
                gateway_state=gateway_state,
                path_id=path,
                supported_protocols=supp_map.get(path),
                path_available=path_avail.get(path, True),
                duplicate_risk_active=_is_dup_risk(path),
                allow_duplicate_risk=allow_duplicate_risk,
            )
            mask[idx] = 1 if ok else 0
            reasons[idx] = reason

        if action_dim <= 10:
            return mask, reasons

        # 2. Action 10: WAIT_FOR_RECEIPT
        if not in_recovery:
            mask[RECOVERY_WAIT_ACTION] = 0
            reasons[RECOVERY_WAIT_ACTION] = "No active transmission awaiting receipt"
        elif r_stat not in UNCERTAIN_RECEIPT_STATES:
            mask[RECOVERY_WAIT_ACTION] = 0
            reasons[RECOVERY_WAIT_ACTION] = f"Receipt status '{r_stat}' is not delayed/uncertain"
        elif remaining_deadline_ms <= self.wait_interval_ms:
            mask[RECOVERY_WAIT_ACTION] = 0
            reasons[RECOVERY_WAIT_ACTION] = (
                f"Remaining deadline ({remaining_deadline_ms:.1f}ms) <= wait window ({self.wait_interval_ms:.1f}ms)"
            )
        else:
            mask[RECOVERY_WAIT_ACTION] = 1
            reasons[RECOVERY_WAIT_ACTION] = "FEASIBLE"

        # 3. Action 11: RETRY_SAME_OPTION
        if not in_recovery or last_option_idx is None or last_protocol is None or last_path_id is None:
            mask[RECOVERY_RETRY_ACTION] = 0
            reasons[RECOVERY_RETRY_ACTION] = "No previous delivery option to retry"
        elif budget_exhausted:
            mask[RECOVERY_RETRY_ACTION] = 0
            reasons[RECOVERY_RETRY_ACTION] = f"Retry budget exhausted ({retries_used}/{retry_budget})"
        else:
            ok, reason = self.filter_action(
                candidate_protocol=last_protocol,
                domain=domain,
                remaining_deadline_ms=remaining_deadline_ms,
                gateway_state=gateway_state,
                path_id=last_path_id,
                supported_protocols=supp_map.get(last_path_id),
                path_available=path_avail.get(last_path_id, True),
                duplicate_risk_active=_is_dup_risk(last_path_id),
                allow_duplicate_risk=allow_duplicate_risk,
            )
            mask[RECOVERY_RETRY_ACTION] = 1 if ok else 0
            reasons[RECOVERY_RETRY_ACTION] = reason

        # 4. Actions 12..13: REROUTE_TO_PATH1 / REROUTE_TO_PATH2 (SDN controller verification gate)
        for act_idx, target_path in (
            (RECOVERY_REROUTE_PATH1_ACTION, "PATH1"),
            (RECOVERY_REROUTE_PATH2_ACTION, "PATH2"),
        ):
            if budget_exhausted:
                mask[act_idx] = 0
                reasons[act_idx] = f"Retry budget exhausted ({retries_used}/{retry_budget})"
                continue
            if not sdn_verified.get(target_path, False):
                mask[act_idx] = 0
                reasons[act_idx] = f"SDN controller cannot verify path change to {target_path}"
                continue
            if not path_avail.get(target_path, True):
                mask[act_idx] = 0
                reasons[act_idx] = f"SDN path {target_path} is unreachable"
                continue
            if in_recovery and last_path_id == target_path:
                mask[act_idx] = 0
                reasons[act_idx] = f"Already routed via {target_path}"
                continue
            if _is_dup_risk(target_path) and not allow_duplicate_risk:
                mask[act_idx] = 0
                reasons[act_idx] = "Unsafe duplicate risk prevents reroute transmission"
                continue

            # Ensure at least one compatible protocol is feasible on target_path
            candidate_protos: List[str] = []
            if last_protocol:
                candidate_protos.append(last_protocol.upper())
            for p in self.registry.get_available_protocols():
                if p not in candidate_protos:
                    candidate_protos.append(p)

            found_ok = False
            last_fail_reason = f"No feasible protocol adapter available on {target_path}"
            for p in candidate_protos:
                ok, reason = self.filter_action(
                    candidate_protocol=p,
                    domain=domain,
                    remaining_deadline_ms=remaining_deadline_ms,
                    gateway_state=gateway_state,
                    path_id=target_path,
                    supported_protocols=supp_map.get(target_path),
                    path_available=True,
                    duplicate_risk_active=False,
                    allow_duplicate_risk=allow_duplicate_risk,
                )
                if ok:
                    found_ok = True
                    break
                last_fail_reason = reason

            mask[act_idx] = 1 if found_ok else 0
            reasons[act_idx] = "FEASIBLE" if found_ok else last_fail_reason

        # 5. Action 14: STOP_OR_EXPIRE
        any_delivery_or_wait = any(mask[i] == 1 for i in range(RECOVERY_STOP_ACTION))
        if in_recovery or not any_delivery_or_wait:
            mask[RECOVERY_STOP_ACTION] = 1
            reasons[RECOVERY_STOP_ACTION] = (
                "FEASIBLE (bounded recovery stop)" if any_delivery_or_wait
                else "FEASIBLE (no safe feasible delivery option remains)"
            )
        else:
            mask[RECOVERY_STOP_ACTION] = 0
            reasons[RECOVERY_STOP_ACTION] = "Healthy initial delivery options available"

        return mask, reasons
