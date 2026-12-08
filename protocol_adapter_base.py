"""
Base Protocol Adapter Interface for Objective 2: Execution Layer
All protocol-specific adapters (HTTP, MQTT, AMQP, CoAP, OPC UA) inherit from this interface,
ensuring consistent dispatch signatures and standardized DeliveryResult feedback.
"""

from abc import ABC, abstractmethod
from typing import Dict, Any, Optional
from delivery_result import DeliveryResult


class BaseProtocolAdapter(ABC):
    def __init__(self, name: str, host: str, port: int):
        self.name = name
        self.host = host
        self.port = port

    @abstractmethod
    def deliver(
        self,
        message: Dict[str, Any],
        qos_profile: Dict[str, Any],
        attempt_count: int = 0,
        timeout_override_s: Optional[float] = None
    ) -> DeliveryResult:
        """
        Dispatches the canonical message to the target application according to protocol specs.
        Returns a structured DeliveryResult.
        """
        pass

    @abstractmethod
    def is_available(self) -> bool:
        """Checks if the destination endpoint / broker is reachable."""
        pass

    def check_late_ack(self, message_id: str) -> Optional[Dict[str, Any]]:
        """Check whether a delayed application ACK arrived after a previous timeout."""
        return None


