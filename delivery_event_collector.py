"""
Objective 2 - Delivery Event Collector

Collects actual delivery events from future protocol bridges.
Persists events in JSONL and reconstructs per-message delivery history.

Supported events:
    SEND_ATTEMPT
    RETRY_ATTEMPT
    ACK_RECEIVED
    DELIVERY_TIMEOUT
    DELIVERY_FAILED
"""

import json
import threading
import uuid

from datetime import datetime, timezone
from pathlib import Path


DEFAULT_LOG = (
    Path(__file__).resolve().parent
    / "logs"
    / "delivery_events"
    / "delivery_events.jsonl"
)

VALID_EVENTS = {
    "SEND_ATTEMPT",
    "RETRY_ATTEMPT",
    "ACK_RECEIVED",
    "DELIVERY_TIMEOUT",
    "DELIVERY_FAILED",
}


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def parse_timestamp(value):
    if not isinstance(value, str) or not value.strip():
        raise ValueError("A valid event timestamp is required.")

    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError("Invalid event timestamp.") from exc

    if parsed.tzinfo is None:
        raise ValueError("Event timestamp must include a timezone.")

    return parsed.astimezone(timezone.utc)


class DeliveryEventCollector:

    def __init__(self, log_path=None):
        self.log_path = Path(log_path or DEFAULT_LOG)
        self.log_path.parent.mkdir(parents=True, exist_ok=True)

        self._lock = threading.RLock()
        self._events = {}
        self._event_ids = set()

        self._load_existing_events()

    def _load_existing_events(self):
        """Restore event history after a process restart."""

        if not self.log_path.exists():
            return

        with self._lock:
            with self.log_path.open("r", encoding="utf-8") as file:
                for line_number, line in enumerate(file, start=1):
                    if not line.strip():
                        continue

                    try:
                        event = json.loads(line)
                        self._validate_event(event)
                        self._apply_event(event)
                    except (ValueError, TypeError, KeyError) as exc:
                        raise ValueError(
                            f"Invalid delivery event at line "
                            f"{line_number}: {exc}"
                        ) from exc

    @staticmethod
    def _validate_event(event):
        if not isinstance(event, dict):
            raise TypeError("Event must be a dictionary.")

        message_id = event.get("message_id")
        event_type = event.get("event_type")
        event_id = event.get("event_id")

        if not isinstance(message_id, str) or not message_id.strip():
            raise ValueError("message_id is required.")

        if event_type not in VALID_EVENTS:
            raise ValueError(f"Unsupported event type: {event_type}")

        if not isinstance(event_id, str) or not event_id.strip():
            raise ValueError("event_id is required.")

        parse_timestamp(event.get("timestamp"))

    def _apply_event(self, event):
        """Update one message's reconstructed delivery history."""

        event_id = event["event_id"]

        if event_id in self._event_ids:
            return False

        message_id = event["message_id"]
        event_type = event["event_type"]

        history = self._events.setdefault(
            message_id,
            {
                "attempt_count": 0,
                "consecutive_failures": 0,
                "acknowledged": None,
                "acknowledgement_status": "UNKNOWN",
                "send_timestamp": None,
                "acknowledgement_timestamp": None,
                "latency_ms": None,
                "error": None,
                "measurement_source": "delivery_event_collector",
            },
        )

        event_time = parse_timestamp(event["timestamp"])

        if event_type in {"SEND_ATTEMPT", "RETRY_ATTEMPT"}:
            history["attempt_count"] += 1
            history["send_timestamp"] = event["timestamp"]
            history["acknowledged"] = None
            history["acknowledgement_status"] = "PENDING"
            history["acknowledgement_timestamp"] = None
            history["latency_ms"] = None
            history["error"] = None

        elif event_type == "ACK_RECEIVED":
            if history["attempt_count"] == 0:
                raise ValueError(
                    "ACK_RECEIVED cannot occur before a send attempt."
                )

            if history["acknowledged"] is True:
                raise ValueError("Message has already been acknowledged.")

            send_time = parse_timestamp(history["send_timestamp"])

            if event_time < send_time:
                raise ValueError(
                    "Acknowledgement timestamp precedes send timestamp."
                )

            history["acknowledged"] = True
            history["acknowledgement_status"] = "ACKNOWLEDGED"
            history["acknowledgement_timestamp"] = event["timestamp"]
            history["latency_ms"] = round(
                (event_time - send_time).total_seconds() * 1000, 3
            )
            history["consecutive_failures"] = 0
            history["error"] = None

        elif event_type in {"DELIVERY_TIMEOUT", "DELIVERY_FAILED"}:
            if history["attempt_count"] == 0:
                raise ValueError(
                    f"{event_type} cannot occur before a send attempt."
                )

            if history["acknowledged"] is True:
                raise ValueError(
                    f"{event_type} cannot occur after acknowledgement."
                )

            history["acknowledged"] = False
            history["acknowledgement_status"] = "NOT_ACKNOWLEDGED"
            history["consecutive_failures"] += 1
            history["error"] = event.get(
                "error",
                event_type,
            )

        self._event_ids.add(event_id)
        return True

    def record_event(
        self,
        message_id,
        event_type,
        timestamp=None,
        error=None,
        event_id=None,
        metadata=None,
    ):
        """
        Record one actual event.

        Emit SEND_ATTEMPT for the initial transmission.
        Emit RETRY_ATTEMPT for each subsequent transmission.
        """

        event = {
            "event_id": event_id or str(uuid.uuid4()),
            "message_id": message_id,
            "event_type": event_type,
            "timestamp": timestamp or utc_now(),
            "error": error,
            "metadata": metadata or {},
        }

        self._validate_event(event)

        with self._lock:
            if event["event_id"] in self._event_ids:
                return {
                    "recorded": False,
                    "reason": "duplicate_event",
                    "event_id": event["event_id"],
                }

            # Validate against a temporary state before persisting.
            previous = self._events.get(message_id)
            previous_copy = dict(previous) if previous else None

            try:
                self._apply_event(event)
            except (ValueError, TypeError, KeyError):
                if previous_copy is None:
                    self._events.pop(message_id, None)
                else:
                    self._events[message_id] = previous_copy
                raise

            try:
                with self.log_path.open("a", encoding="utf-8") as file:
                    file.write(json.dumps(event) + "\n")
                    file.flush()
            except OSError:
                self._event_ids.discard(event["event_id"])
                if previous_copy is None:
                    self._events.pop(message_id, None)
                else:
                    self._events[message_id] = previous_copy
                raise

        return {
            "recorded": True,
            "event_id": event["event_id"],
            "message_id": message_id,
            "event_type": event_type,
        }

    def get_delivery_history(self, message_id):
        """Return a copy compatible with state_observer.observe_state()."""

        with self._lock:
            history = self._events.get(message_id)

            if history is None:
                return None

            return dict(history)

    def get_all_message_ids(self):
        with self._lock:
            return list(self._events.keys())


if __name__ == "__main__":
    collector = DeliveryEventCollector()

    print("Delivery Event Collector initialized.")
    print(f"Event log: {collector.log_path}")
    print(f"Recovered messages: {len(collector.get_all_message_ids())}")
