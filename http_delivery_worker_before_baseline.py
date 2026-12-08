import argparse
import json
import time
import urllib.request
from datetime import datetime, timezone

from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata
from kafka_adapter import process_kafka_record
from qos_module import load_policies
from delivery_state_integration import DeliveryStateIntegration

BROKER = "192.168.0.21:9092"
TOPIC = "city.telemetry.semantic"
RECEIVER = "http://127.0.0.1:18080/deliver"
GROUP = "objective2-http-delivery-live-01"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def send_http(message):
    body = json.dumps(message).encode("utf-8")
    request = urllib.request.Request(
        RECEIVER,
        data=body,
        headers={"Content-Type": "application/json"},
        method="POST",
    )

    start = time.perf_counter()

    with urllib.request.urlopen(request, timeout=5) as response:
        result = json.loads(response.read().decode("utf-8"))

    ack_timestamp = utc_now()
    elapsed_ms = (time.perf_counter() - start) * 1000

    if not result.get("acknowledged"):
        raise RuntimeError(f"Receiver did not acknowledge: {result}")
    if result.get("message_id") != message["message_id"]:
        raise RuntimeError("ACK message_id does not match sent message")

    return result, elapsed_ms, ack_timestamp


def run(max_messages, wait_seconds):
    policies = load_policies("qos_policies.json")
    integration = DeliveryStateIntegration()

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[BROKER],
        group_id=GROUP,
        enable_auto_commit=False,
        auto_offset_reset="latest",
        max_poll_records=1,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    print(f"Waiting for new Kafka records on {TOPIC}...")
    print(f"HTTP receiver: {RECEIVER}")
    print(f"Consumer group: {GROUP}")

    processed = 0
    deadline = time.monotonic() + wait_seconds

    try:
        while processed < max_messages and time.monotonic() < deadline:
            batches = consumer.poll(timeout_ms=1000, max_records=1)

            for records in batches.values():
                for record in records:
                    record_id = (
                        f"{record.topic}:{record.partition}:{record.offset}"
                    )
                    # Checkpoint the current record before attempting delivery.
                    # If delivery fails, the next worker run can retry this record.
                    tp = TopicPartition(record.topic, record.partition)
                    consumer.commit({
                        tp: OffsetAndMetadata(record.offset, "")
                    })

                    result = process_kafka_record(
                        record.value, policies, record_id=record_id
                    )
                    message = result["enriched_message"]
                    message_id = message["message_id"]

                    try:
                        send_timestamp = utc_now()

                        # Record transmission before sending, without
                        # running the State Observer.
                        integration.collector.record_event(
                            message_id=message_id,
                            event_type="SEND_ATTEMPT",
                            timestamp=send_timestamp,
                            metadata={
                                "transport": "HTTP",
                                "record_id": record_id,
                            },
                        )

                        ack, elapsed_ms, ack_timestamp = send_http(message)

                        # Update delivery history and State Observer after ACK.
                        integration.record_delivery_event(
                            message,
                            message_id,
                            "ACK_RECEIVED",
                            timestamp=ack_timestamp,
                            metadata={
                                "transport": "HTTP",
                                "http_round_trip_ms": round(elapsed_ms, 3),
                                "receiver_ack_id": ack.get("ack_id"),
                                "receiver_ack_timestamp": ack.get("acknowledged_at"),
                            },
                        )

                        consumer.commit()
                        processed += 1
                        print(
                            f"DELIVERED: {message_id} | "
                            f"HTTP ACK received | {elapsed_ms:.3f} ms"
                        )

                    except Exception as exc:
                        integration.record_delivery_event(
                            message, message_id, "DELIVERY_FAILED",
                            error=str(exc),
                            metadata={"transport": "HTTP", "record_id": record_id},
                        )
                        print(f"DELIVERY FAILED: {message_id}: {exc}")
                        raise

        print(f"Worker finished. Successfully delivered: {processed}")

    finally:
        consumer.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-messages", type=int, default=1)
    parser.add_argument("--wait-seconds", type=int, default=120)
    args = parser.parse_args()

    if args.max_messages < 1 or args.wait_seconds < 1:
        parser.error("max-messages and wait-seconds must be positive")

    run(args.max_messages, args.wait_seconds)
