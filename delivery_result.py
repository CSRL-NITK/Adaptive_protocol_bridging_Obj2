"""
Common DeliveryResult Model for Objective 2: Adaptive Protocol Bridging
Represents delivery execution feedback with comprehensive ACK classification,
precise latency measurement, and granular failure diagnostics.
"""

from dataclasses import dataclass, field
from enum import Enum
import time
from typing import Optional, Dict, Any


class DeliveryStatus(str, Enum):
    SUCCESS_APPLICATION_ACK = "SUCCESS_APPLICATION_ACK"  # Verified end-to-end receipt by target application
    SUCCESS_BROKER_ACK = "SUCCESS_BROKER_ACK"            # Transport/broker hop acknowledged (e.g. MQTT PUBACK)
    FAILED_TIMEOUT = "FAILED_TIMEOUT"                    # Transmission or ACK response timed out
    FAILED_CONNECTION = "FAILED_CONNECTION"              # Target host, port or broker unreachable
    FAILED_RETRY_EXHAUSTED = "FAILED_RETRY_EXHAUSTED"    # Maximum retry budget exceeded
    FAILED_NO_FEASIBLE_ACTION = "FAILED_NO_FEASIBLE_ACTION"  # No eligible protocol/gateway available
    FAILED_DEADLINE_BREACH = "FAILED_DEADLINE_BREACH"    # Hard QoS deadline expired before delivery
    UNCERTAIN = "UNCERTAIN"                              # Unknown state (e.g. no ACK protocol)


class AckType(str, Enum):
    APPLICATION = "APPLICATION"  # Confirmed by application layer
    BROKER = "BROKER"            # Confirmed by intermediary broker
    TRANSPORT = "TRANSPORT"      # Transport-level hop acknowledgement
    NONE = "NONE"                # No ACK received or supported


VALID_PROTOCOLS = {"HTTP", "MQTT", "AMQP", "COAP", "OPCUA"}


@dataclass
class DeliveryResult:
    message_id: str
    protocol: str
    gateway: str
    status: DeliveryStatus
    latency_ms: Optional[float]
    ack_type: AckType = AckType.NONE
    error_code: Optional[str] = None
    retry_count: int = 0
    attempt_timestamp: float = field(default_factory=time.time)
    details: Dict[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if not isinstance(self.protocol, str) or self.protocol.upper() not in VALID_PROTOCOLS:
            raise ValueError(f"Unsupported protocol: {self.protocol!r}")
        self.protocol = self.protocol.upper()

        if isinstance(self.status, str) and not isinstance(self.status, DeliveryStatus):
            self.status = DeliveryStatus(self.status)
        if isinstance(self.ack_type, str) and not isinstance(self.ack_type, AckType):
            self.ack_type = AckType(self.ack_type)

        if isinstance(self.retry_count, bool) or not isinstance(self.retry_count, int) or self.retry_count < 0:
            raise ValueError(f"retry_count must be a non-negative int, got {self.retry_count!r}")

        if self.latency_ms is not None:
            if isinstance(self.latency_ms, bool) or not isinstance(self.latency_ms, (int, float)) or self.latency_ms < 0:
                raise ValueError(f"latency_ms must be non-negative, got {self.latency_ms!r}")

        if self.status == DeliveryStatus.SUCCESS_APPLICATION_ACK and self.ack_type != AckType.APPLICATION:
            raise ValueError("SUCCESS_APPLICATION_ACK requires AckType.APPLICATION")

    @property
    def error(self) -> Optional[str]:
        return self.error_code

    @property
    def is_success(self) -> bool:
        return self.status in (DeliveryStatus.SUCCESS_APPLICATION_ACK, DeliveryStatus.SUCCESS_BROKER_ACK)

    @property
    def success(self) -> bool:
        return self.is_success

    @property
    def is_confirmed_delivery(self) -> bool:
        return self.status == DeliveryStatus.SUCCESS_APPLICATION_ACK

    @property
    def attempt_count(self) -> int:
        return self.retry_count + 1

    def to_dict(self) -> Dict[str, Any]:
        return {
            "message_id": self.message_id,
            "protocol": self.protocol,
            "gateway": self.gateway,
            "status": self.status.value if isinstance(self.status, Enum) else self.status,
            "latency_ms": round(self.latency_ms, 3) if self.latency_ms is not None else None,
            "ack_type": self.ack_type.value if isinstance(self.ack_type, Enum) else self.ack_type,
            "error_code": self.error_code,
            "retry_count": self.retry_count,
            "attempt_timestamp": self.attempt_timestamp,
            "details": self.details,
            "success": self.is_success,
            "is_success": self.is_success,
            "is_confirmed_delivery": self.is_confirmed_delivery
        }


def classify_exception_status(exc: Any) -> DeliveryStatus:
    """Map a transport or delivery exception to a standardized DeliveryStatus."""
    if isinstance(exc, TimeoutError):
        return DeliveryStatus.FAILED_TIMEOUT
    text = str(exc).lower()
    if "deadline" in text or "expired" in text:
        return DeliveryStatus.FAILED_DEADLINE_BREACH
    if "timeout" in text or "timed out" in text:
        return DeliveryStatus.FAILED_TIMEOUT
    return DeliveryStatus.FAILED_CONNECTION


def make_failure_result(
    protocol: str,
    message_id: str = "unknown",
    error_message: Any = "",
    status: DeliveryStatus = DeliveryStatus.FAILED_CONNECTION,
    attempt_count: int = 1,
    gateway: str = "local",
    details: Optional[Dict[str, Any]] = None,
    latency_ms: Optional[float] = None,
) -> DeliveryResult:
    """Helper factory for standardized failure outcomes."""
    err_str = str(error_message) if error_message is not None else ""
    merged_details = dict(details) if details else {}
    merged_details.setdefault("error", err_str)
    return DeliveryResult(
        message_id=message_id,
        protocol=protocol,
        gateway=gateway,
        status=status,
        latency_ms=round(float(latency_ms), 3) if latency_ms is not None else None,
        ack_type=AckType.NONE,
        error_code=err_str,
        retry_count=max(0, attempt_count - 1),
        details=merged_details,
    )
