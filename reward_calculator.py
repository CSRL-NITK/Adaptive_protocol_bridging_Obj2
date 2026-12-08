"""
Reward Calculation Module for Objective 2: DDQN Adaptive Bridging & Recovery
Calculates multi-objective rewards evaluating receiver-confirmed on-time delivery,
late/broker outcomes, duplicate-effect costs, bounded WAIT_FOR_RECEIPT costs,
graceful STOP_OR_EXPIRE costs, retry penalties, switching overhead, and live
Omada SDN congestion / reroute penalties.
"""

from typing import Any, Dict, Optional
from delivery_result import AckType, DeliveryResult, DeliveryStatus


class RewardCalculator:
    def __init__(
        self,
        alpha_deadline_bonus: float = 3.0,
        beta_latency_penalty: float = 0.05,
        switch_penalty: float = 2.0,
        retry_step_penalty: float = 1.0,
        duplicate_penalty: float = 15.0,
        wait_step_cost: float = 0.5,
        stop_expire_penalty: float = 12.0,
        stop_no_safe_option_penalty: float = 5.0,
        sdn_reroute_cost: float = 1.0,
    ):
        self.alpha = alpha_deadline_bonus
        self.beta = beta_latency_penalty
        self.switch_penalty = switch_penalty
        self.retry_step_penalty = retry_step_penalty
        self.duplicate_penalty = duplicate_penalty
        self.wait_step_cost = wait_step_cost
        self.stop_expire_penalty = stop_expire_penalty
        self.stop_no_safe_option_penalty = stop_no_safe_option_penalty
        self.sdn_reroute_cost = sdn_reroute_cost

    def calculate_reward(
        self,
        result: DeliveryResult,
        qos_profile: Dict[str, Any],
        is_protocol_switch: bool = False,
        congestion_cost: float = 0.0,
        duplicate_effect: bool = False,
        is_sdn_reroute: bool = False,
        total_elapsed_ms: Optional[float] = None,
    ) -> float:
        """Compute scalar RL reward R_t for one delivery step."""
        deadline_ms = float(qos_profile.get("deadline_ms", 2000))
        step_latency_ms = float(result.latency_ms if result.latency_ms is not None else deadline_ms * 2.0)
        effective_latency = float(total_elapsed_ms) if total_elapsed_ms is not None else step_latency_ms

        is_on_time = effective_latency <= deadline_ms

        # 1. Outcome evaluation
        if result.success and result.ack_type in (AckType.APPLICATION, "APPLICATION"):
            if is_on_time:
                rem_ratio = max(0.0, (deadline_ms - effective_latency) / max(1.0, deadline_ms))
                base_reward = 10.0 + (self.alpha * rem_ratio) - (self.beta * step_latency_ms)
            else:
                base_reward = -10.0 - (self.beta * (effective_latency - deadline_ms))

        elif result.success and result.ack_type in (AckType.BROKER, AckType.TRANSPORT, "BROKER", "TRANSPORT"):
            if is_on_time:
                base_reward = 4.0 - (self.beta * step_latency_ms)
            else:
                base_reward = -12.0

        elif result.status in (DeliveryStatus.FAILED_TIMEOUT, "TIMEOUT"):
            base_reward = -20.0

        elif result.status in (
            DeliveryStatus.FAILED_CONNECTION,
            DeliveryStatus.FAILED_RETRY_EXHAUSTED,
            DeliveryStatus.FAILED_NO_FEASIBLE_ACTION,
            "FAILED",
        ):
            base_reward = -25.0

        elif result.status in (DeliveryStatus.FAILED_DEADLINE_BREACH, "EXPIRED"):
            base_reward = -15.0

        else:
            base_reward = -10.0

        # 2. Retry attempt penalty
        if hasattr(result, "retry_count"):
            retry_cnt = int(result.retry_count)
        else:
            retry_cnt = max(0, getattr(result, "attempt_count", 1) - 1)
        if retry_cnt > 0:
            base_reward -= (self.retry_step_penalty * retry_cnt)

        # 3. Protocol / option switching penalty (avoids thrashing)
        if is_protocol_switch:
            base_reward -= self.switch_penalty

        # 4. Duplicate application side-effect penalty (-C_duplicate)
        if duplicate_effect:
            base_reward -= self.duplicate_penalty

        # 5. Live Omada SDN link congestion and policy-reroute cost
        if is_sdn_reroute:
            base_reward -= self.sdn_reroute_cost
        base_reward -= float(congestion_cost or 0.0)

        return round(base_reward, 4)

    def calculate_wait_reward(
        self,
        confirmed_during_wait: bool,
        qos_profile: Dict[str, Any],
        waited_ms: float,
        total_elapsed_ms: float,
    ) -> float:
        """Reward WAIT_FOR_RECEIPT: high positive reward if delayed ACK confirms cleanly."""
        deadline_ms = float(qos_profile.get("deadline_ms", 2000))
        if confirmed_during_wait:
            if total_elapsed_ms <= deadline_ms:
                rem_ratio = max(0.0, (deadline_ms - total_elapsed_ms) / max(1.0, deadline_ms))
                return round(10.0 + (self.alpha * rem_ratio) - self.wait_step_cost - (self.beta * waited_ms), 4)
            return round(-10.0 - (self.beta * (total_elapsed_ms - deadline_ms)) - self.wait_step_cost, 4)
        return round(-self.wait_step_cost - (self.beta * min(waited_ms, 50.0)), 4)

    def calculate_stop_reward(self, had_safe_feasible_option: bool) -> float:
        """
        Reward STOP_OR_EXPIRE:
          - If no safe/feasible delivery action existed, incurs small bounded expiry penalty
            (strictly better than triggering timeout/connection failure or unsafe duplicate).
          - If safe delivery options existed, incurs full early-stop penalty.
        """
        penalty = self.stop_expire_penalty if had_safe_feasible_option else self.stop_no_safe_option_penalty
        return round(-float(penalty), 4)
