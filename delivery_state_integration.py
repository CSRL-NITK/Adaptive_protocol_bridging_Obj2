import json
import threading
import uuid
from datetime import datetime, timezone
from pathlib import Path

from delivery_event_collector import DeliveryEventCollector
from state_observer import observe_state


PROJECT_DIR = Path(__file__).resolve().parent
DEFAULT_OUTPUT = PROJECT_DIR / "logs" / "delivery_state_updates.jsonl"
GATEWAY_HOST_IP = "192.168.0.21"


class DeliveryStateIntegration:
    """
    Connects actual protocol-bridge delivery events to the State Observer.

    Expected event types:
      SEND_ATTEMPT
      RETRY_ATTEMPT
      ACK_RECEIVED
      DELIVERY_TIMEOUT
      DELIVERY_FAILED

    This module does not transmit messages. The protocol bridge must call
    record_delivery_event() when the corresponding event actually occurs.
    """

    def __init__(
        self,
        collector=None,
        output_path=DEFAULT_OUTPUT,
        gateway_host_ip=GATEWAY_HOST_IP,
    ):
        self.collector = collector or DeliveryEventCollector()
        self.output_path = Path(output_path)
        self.output_path.parent.mkdir(parents=True, exist_ok=True)
        self.gateway_host_ip = gateway_host_ip
        self._lock = threading.Lock()

    def record_delivery_event(
        self,
        message,
        message_id,
        event_type,
        timestamp=None,
        error=None,
        event_id=None,
        metadata=None,
    ):
        """
        Record one bridge event, then generate a fresh state observation.

        `message` must be the QoS-enriched message used by Objective 2.
        `message_id` must remain consistent across retries and ACKs.
        """

        if not isinstance(message, dict):
            raise TypeError("message must be a dictionary")

        if not isinstance(message_id, str) or not message_id.strip():
            raise ValueError("message_id must be a non-empty string")

        event_result = self.collector.record_event(
            message_id=message_id,
            event_type=event_type,
            timestamp=timestamp,
            error=error,
            event_id=event_id or str(uuid.uuid4()),
            metadata=metadata,
        )

        history = self.collector.get_delivery_history(message_id)

        state = observe_state(
            message=message,
            delivery_history=history,
            gateway_host_ip=self.gateway_host_ip,
            enable_icmp_probe=False,
        )

        output_record = {
            "record_id": str(uuid.uuid4()),
            "recorded_at": datetime.now(timezone.utc).isoformat(),
            "message_id": message_id,
            "event_type": event_type,
            "event_result": event_result,
            "delivery_history": history,
            "state": state,
        }

        with self._lock:
            with self.output_path.open("a", encoding="utf-8") as file:
                file.write(json.dumps(output_record, default=str) + "\n")
                file.flush()

        return output_record


if __name__ == "__main__":
    integration = DeliveryStateIntegration()

    print("Delivery State Integration initialized.")
    print(f"Collector log: {integration.collector.log_path}")
    print(f"Observation log: {integration.output_path}")
    print("Waiting for calls from a protocol bridge.")
    print("No messages are transmitted by this module.")
