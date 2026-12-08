import argparse
import json
import threading
import time
import uuid
from datetime import datetime, timezone

import paho.mqtt.client as mqtt
from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata

from kafka_adapter import process_kafka_record
from qos_module import load_policies
from delivery_state_integration import DeliveryStateIntegration
from delivery_result import (
    AckType,
    DeliveryResult,
    DeliveryStatus,
    classify_exception_status,
    make_failure_result,
)

BROKER = "192.168.0.21:9092"
TOPIC = "city.telemetry.semantic"
GROUP = "objective2-mqtt-baseline-100"

MQTT_HOST = "127.0.0.1"
MQTT_PORT = 1886
DELIVERY_TOPIC = "objective2/deliver"
ACK_TOPIC = "objective2/ack"

pending_acks = {}
pending_lock = threading.Lock()
connected = threading.Event()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def on_connect(client, userdata, flags, reason_code, properties):
    print("MQTT worker connected:", reason_code, flush=True)

    if reason_code == 0:
        client.subscribe(ACK_TOPIC, qos=1)
        connected.set()


def on_message(client, userdata, msg):
    try:
        ack = json.loads(msg.payload.decode("utf-8"))
        message_id = ack.get("message_id")

        if not ack.get("acknowledged") or not message_id:
            return

        with pending_lock:
            event = pending_acks.get(message_id)

            # If exactly one message is pending, an unmatched ACK can
            # be delivered to that waiter so send_mqtt() detects the
            # message_id mismatch instead of reporting a false timeout.
            if event is None and len(pending_acks) == 1:
                event = next(iter(pending_acks.values()))

        if event is not None:
            event["ack"] = ack
            event["received_at"] = utc_now()
            event["received_perf"] = time.perf_counter()
            event["event"].set()

    except Exception as exc:
        print("ACK processing error:", exc, flush=True)


def send_mqtt(
    client,
    message,
    delivery_topic=None,
    timeout_seconds=5,
    pending_map=None,
    map_lock=None,
):
    message_id = message["message_id"]
    target_topic = delivery_topic or DELIVERY_TOPIC
    acks_map = pending_map if pending_map is not None else pending_acks
    acks_lock = map_lock if map_lock is not None else pending_lock
    event = {"event": threading.Event()}

    with acks_lock:
        if message_id in acks_map:
            raise RuntimeError("Message already awaiting ACK")
        acks_map[message_id] = event

    start = time.perf_counter()

    try:
        info = client.publish(
            target_topic,
            json.dumps(message),
            qos=1
        )

        if info.rc != mqtt.MQTT_ERR_SUCCESS:
            raise RuntimeError(f"MQTT publish failed: {info.rc}")

        info.wait_for_publish(timeout=timeout_seconds)

        if not info.is_published():
            raise TimeoutError("MQTT broker PUBACK timeout")

        if not event["event"].wait(timeout=timeout_seconds):
            raise TimeoutError("Application ACK timeout")

        elapsed_ms = (
            event["received_perf"] - start
        ) * 1000

        ack = event["ack"]

        if ack.get("message_id") != message_id:
            raise RuntimeError("ACK message_id mismatch")

        return ack, elapsed_ms, event["received_at"]

    finally:
        with acks_lock:
            acks_map.pop(message_id, None)


def run(max_messages, wait_seconds):
    policies = load_policies("qos_policies.json")
    integration = DeliveryStateIntegration()

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"objective2-mqtt-worker-{uuid.uuid4().hex[:8]}",
        protocol=mqtt.MQTTv311
    )

    client.on_connect = on_connect
    client.on_message = on_message

    client.connect(MQTT_HOST, MQTT_PORT, keepalive=60)
    client.loop_start()

    if not connected.wait(timeout=10):
        client.loop_stop()
        raise TimeoutError("Could not connect to isolated MQTT broker")

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[BROKER],
        group_id=GROUP,
        enable_auto_commit=False,
        auto_offset_reset="latest",
        max_poll_records=1,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    print("MQTT delivery worker started.", flush=True)
    print("Kafka topic:", TOPIC, flush=True)
    print("Consumer group:", GROUP, flush=True)
    print("Delivery topic:", DELIVERY_TOPIC, flush=True)
    print("ACK topic:", ACK_TOPIC, flush=True)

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

                    tp = TopicPartition(record.topic, record.partition)

                    consumer.commit({
                        tp: OffsetAndMetadata(record.offset, "")
                    })

                    result = process_kafka_record(
                        record.value,
                        policies,
                        record_id=record_id
                    )

                    message = result["enriched_message"]
                    message_id = message["message_id"]

                    delivery_confirmed = False
                    try:
                        integration.collector.record_event(
                            message_id=message_id,
                            event_type="SEND_ATTEMPT",
                            timestamp=utc_now(),
                            metadata={
                                "transport": "MQTT",
                                "record_id": record_id,
                            },
                        )

                        ack, elapsed_ms, ack_timestamp = send_mqtt(
                            client, message
                        )

                        delivery_confirmed = True

                        delivery_result = DeliveryResult(
                            message_id=message_id,
                            protocol="MQTT",
                            gateway=f"{MQTT_HOST}:{MQTT_PORT}",
                            status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
                            latency_ms=round(elapsed_ms, 3),
                            ack_type=AckType.APPLICATION,
                            retry_count=0,
                            details={
                                "measurement": "mqtt_publish_to_application_ack",
                                "broker_puback_received": True,
                                "qos": 1,
                                "receiver_ack_id": ack.get("ack_id"),
                                "receiver_ack_timestamp": ack.get(
                                    "acknowledged_at"
                                ),
                                "record_id": record_id,
                            },
                        )

                        integration.record_delivery_event(
                            message,
                            message_id,
                            "ACK_RECEIVED",
                            timestamp=ack_timestamp,
                            metadata={
                                "transport": "MQTT",
                                "mqtt_application_round_trip_ms": round(
                                    elapsed_ms, 3
                                ),
                                "receiver_ack_id": ack.get("ack_id"),
                                "receiver_ack_timestamp": ack.get(
                                    "acknowledged_at"
                                ),
                                "delivery_result": delivery_result.to_dict(),
                            },
                        )

                        consumer.commit()
                        processed += 1

                        print(
                            f"DELIVERED: {message_id} | "
                            f"MQTT application ACK | {elapsed_ms:.3f} ms",
                            flush=True
                        )

                        print(
                            "COMMON RESULT:",
                            delivery_result.to_dict(),
                            flush=True
                        )

                    except Exception as exc:
                        if delivery_confirmed:
                            print('POST-ACK BOOKKEEPING ERROR:', exc)
                            raise
                        failure_result = make_failure_result(
                            protocol="MQTT",
                            message_id=message_id,
                            error_message=str(exc),
                            status=classify_exception_status(exc),
                            gateway=f"{MQTT_HOST}:{MQTT_PORT}",
                            details={
                                "measurement": "mqtt_publish_to_application_ack",
                                "record_id": record_id,
                            },
                        )
                        integration.record_delivery_event(
                            message,
                            message_id,
                            "DELIVERY_FAILED",
                            error=str(exc),
                            metadata={
                                "transport": "MQTT",
                                "record_id": record_id,
                                "delivery_result": failure_result.to_dict(),
                            },
                        )
                        print(
                            "COMMON FAILURE RESULT:",
                            failure_result.to_dict(),
                            flush=True
                        )
                        print(
                            f"DELIVERY FAILED: {message_id}: {exc}",
                            flush=True
                        )
                        raise

        print(
            f"Worker finished. Successfully delivered: {processed}",
            flush=True
        )

    finally:
        consumer.close()
        client.disconnect()
        client.loop_stop()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-messages", type=int, default=1)
    parser.add_argument("--wait-seconds", type=int, default=120)
    args = parser.parse_args()

    if args.max_messages < 1 or args.wait_seconds < 1:
        parser.error("Arguments must be positive")

    run(args.max_messages, args.wait_seconds)
