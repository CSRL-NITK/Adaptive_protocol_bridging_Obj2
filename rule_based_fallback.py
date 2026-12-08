"""
Deterministic Rule-Based Controller & Safety Fallback for Objective 2.
Serves two roles required by the architecture:
  1. Matched baseline controller (RQ1) across all 5 protocols, Omada SDN paths,
     and bounded recovery actions.
  2. Deterministic fallback controller if DDQN inference or telemetry fails.
"""

from typing import Any, Dict, List, Optional

from action_feasibility_filter import ActionFeasibilityFilter
from protocol_registry import (
    ACTION_MAP,
    RECOVERY_REROUTE_PATH1_ACTION,
    RECOVERY_REROUTE_PATH2_ACTION,
    RECOVERY_RETRY_ACTION,
    RECOVERY_STOP_ACTION,
    RECOVERY_WAIT_ACTION,
)


class RuleBasedFallbackController:
    """
    Deterministic cross-layer rule-based decision controller:
      - Selects lowest-cost feasible (protocol, path) option ranked dynamically by
        empirical latency EMA + live path RTT + Omada SDN congestion cost.
      - Uses WAIT_FOR_RECEIPT once if broker/delayed ACK is pending.
      - Prefers controller-verified REROUTE_TO_PATH_j when failing on active path.
      - Cleanly stops via STOP_OR_EXPIRE when no safe feasible delivery option remains.
    """

    def __init__(self, feasibility_filter: Optional[ActionFeasibilityFilter] = None):
        self.feasibility_filter = feasibility_filter
        self._waited_once = False

    def reset_episode(self) -> None:
        self._waited_once = False

    def select_action(
        self,
        obs: List[float],
        action_mask: List[int],
        env_state: Optional[Dict[str, Any]] = None,
        attempt_count: int = 0,
        last_path_id: Optional[str] = None,
        receipt_status: str = "unknown",
    ) -> int:
        action_dim = len(action_mask)
        feasible = [idx for idx, m in enumerate(action_mask) if m == 1]
        if not feasible:
            return RECOVERY_STOP_ACTION if action_dim >= 15 else 0

        # 1. During recovery: wait once if delayed/broker receipt is uncertain
        if (
            action_dim >= 15
            and attempt_count >= 1
            and not self._waited_once
            and RECOVERY_WAIT_ACTION in feasible
            and str(receipt_status).lower() in ("delayed_or_broker", "broker", "missing_uncertain", "pending")
        ):
            self._waited_once = True
            return RECOVERY_WAIT_ACTION

        # 2. If recovery is active on a failed path and SDN verified reroute exists, use REROUTE_TO_PATH_j
        if action_dim >= 15 and attempt_count >= 1:
            if last_path_id == "PATH1" and RECOVERY_REROUTE_PATH2_ACTION in feasible:
                return RECOVERY_REROUTE_PATH2_ACTION
            if last_path_id == "PATH2" and RECOVERY_REROUTE_PATH1_ACTION in feasible:
                return RECOVERY_REROUTE_PATH1_ACTION

        # 3. Rank feasible delivery options (0..9) dynamically by expected latency + path RTT + SDN load
        net = (env_state or {}).get("network_state", {}) if env_state else {}
        sdn_paths = ((env_state or {}).get("sdn_state", {}) or {}).get("paths", {})
        option_candidates: List[tuple] = []

        for idx in feasible:
            if idx >= 10:
                continue
            proto, path_id = ACTION_MAP[idx]
            ema_lat = (
                self.feasibility_filter.get_expected_latency(proto, path_id)
                if self.feasibility_filter is not None
                else 0.0
            )
            rtt_key = "path1_rtt_ms" if path_id == "PATH1" else "path2_rtt_ms"
            rtt = net.get(rtt_key)
            rtt_val = float(rtt) if isinstance(rtt, (int, float)) else 200.0
            cong = float((sdn_paths.get(path_id) or {}).get("congestion_cost", 0.0) or 0.0)
            score = ema_lat + rtt_val + (cong * 10.0)
            option_candidates.append((score, idx))

        if option_candidates:
            option_candidates.sort(key=lambda item: item[0])
            return option_candidates[0][1]

        # 4. Otherwise retry same option if feasible, or safe stop
        if action_dim >= 15 and RECOVERY_RETRY_ACTION in feasible:
            return RECOVERY_RETRY_ACTION
        if action_dim >= 15 and RECOVERY_STOP_ACTION in feasible:
            return RECOVERY_STOP_ACTION
        return feasible[0]
