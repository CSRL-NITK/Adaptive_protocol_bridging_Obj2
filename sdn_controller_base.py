"""
Abstract SDN Controller Interface for Objective 2: Adaptive Multi-Path Control.
Defines standardized telemetry and path-verification contracts so the DDQN
agent and ActionFeasibilityFilter treat stale/unverified SDN state honestly.
"""

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional


@dataclass
class SDNPathTelemetry:
    """Measured SDN control-plane and link-layer state for one physical path."""

    path_id: str
    controller_reachable: bool = False
    verified: bool = False
    status: str = "NOT_CONFIGURED"  # MEASURED | STALE | UNVERIFIED | UNREACHABLE | NOT_CONFIGURED
    link_up: Optional[bool] = None
    utilization_ratio: Optional[float] = None
    packet_drop_rate: Optional[float] = None
    rtt_ms: Optional[float] = None
    policy_routing_id: Optional[str] = None
    policy_routing_enabled: Optional[bool] = None
    attached_device_name: Optional[str] = None
    attached_port: Optional[int] = None
    congestion_cost: float = 0.0
    observed_at_epoch: float = 0.0
    telemetry_age_s: float = 0.0
    is_stale: bool = True
    details: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "path_id": self.path_id,
            "controller_reachable": self.controller_reachable,
            "verified": self.verified,
            "status": self.status,
            "link_up": self.link_up,
            "utilization_ratio": self.utilization_ratio,
            "packet_drop_rate": self.packet_drop_rate,
            "rtt_ms": self.rtt_ms,
            "policy_routing_id": self.policy_routing_id,
            "policy_routing_enabled": self.policy_routing_enabled,
            "attached_device_name": self.attached_device_name,
            "attached_port": self.attached_port,
            "congestion_cost": round(float(self.congestion_cost), 4),
            "observed_at_epoch": self.observed_at_epoch,
            "telemetry_age_s": round(float(self.telemetry_age_s), 3),
            "is_stale": self.is_stale,
            "details": self.details,
        }


@dataclass
class SDNControlDecision:
    """Outcome of requesting and verifying an SDN path selection/reroute."""

    requested_path_id: str
    executed: bool
    verified: bool
    control_latency_ms: float
    action_taken: str
    reason: str
    policy_rule_id: Optional[str] = None
    telemetry: Optional[SDNPathTelemetry] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "requested_path_id": self.requested_path_id,
            "executed": self.executed,
            "verified": self.verified,
            "control_latency_ms": round(float(self.control_latency_ms), 3),
            "action_taken": self.action_taken,
            "reason": self.reason,
            "policy_rule_id": self.policy_rule_id,
            "telemetry": self.telemetry.to_dict() if self.telemetry else None,
        }


class BaseSDNController(ABC):
    """Interface implemented by real SDN controller clients (e.g., Omada) and test doubles."""

    @property
    @abstractmethod
    def is_connected(self) -> bool:
        """Return True if controller authentication succeeded and session is active."""

    @property
    @abstractmethod
    def active_path_id(self) -> Optional[str]:
        """Return currently selected/verified active SDN path ID, if tracked."""

    @abstractmethod
    def get_configured_paths(self) -> List[str]:
        """Return ordered SDN path IDs managed by this controller."""

    @abstractmethod
    def get_path_configs(self) -> Dict[str, Dict[str, Any]]:
        """Return path endpoint configuration dictionaries keyed by path_id."""

    @abstractmethod
    def refresh_telemetry(self, force: bool = False) -> Dict[str, SDNPathTelemetry]:
        """Query live SDN controller telemetry across all configured paths."""

    @abstractmethod
    def get_path_telemetry(self, path_id: str) -> SDNPathTelemetry:
        """Return latest telemetry snapshot for ``path_id``, marking staleness accurately."""

    @abstractmethod
    def can_verify_path_change(self, path_id: str) -> bool:
        """Return True iff the controller can verify forwarding/policy state for ``path_id``."""

    @abstractmethod
    def apply_and_verify_path(
        self,
        path_id: str,
        force_verify: bool = False,
    ) -> SDNControlDecision:
        """Apply (if policy-controlled) and read-back verify SDN path selection."""
