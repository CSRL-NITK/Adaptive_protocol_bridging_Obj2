import argparse
import json
import threading
import time
import uuid
from datetime import datetime, timezone

import pika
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
GROUP = "objective2-amqp-baseline-100"

AMQP_HOST = "127.0.0.1"
AMQP_PORT = 5672
AMQP_USER = "guest"
AMQP_PASS = "guest"
DELIVERY_QUEUE = "objective2.deliver"
ACK_QUEUE = "objective2.ack"

pending_acks = {}
pending_lock = threading.Lock()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def on_ack_received(ch, method, properties, body):
    try:
        ack = json.loads(body.decode("utf-8"))
        message_id = ack.get("message_id")

        if not ack.get("acknowledged") or not message_id:
            ch.basic_ack(delivery_tag=method.delivery_tag)
            return

        with pending_lock:
            event = pending_acks.get(message_id)

            if event is None and len(pending_acks) == 1:
                event = next(iter(pending_acks.values()))

        if event is not None:
            event["ack"] = ack
            event["received_at"] = utc_now()
            event["received_perf"] = time.perf_counter()
            event["event"].set()

        ch.basic_ack(delivery_tag=method.delivery_tag)

    except Exception as exc:
        print("AMQP ACK processing error:", exc, flush=True)
        try:
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:
            pass


def send_amqp(
    publish_channel,
    message,
    timeout_seconds=5,
    delivery_queue=None,
    pending_map=None,
    map_lock=None,
):
    message_id = message["message_id"]
    target_queue = delivery_queue or DELIVERY_QUEUE
    acks_map = pending_map if pending_map is not None else pending_acks
    acks_lock = map_lock if map_lock is not None else pending_lock
    event = {"event": threading.Event()}

    with acks_lock:
        if message_id in acks_map:
            raise RuntimeError("Message already awaiting ACK")
        acks_map[message_id] = event

    start = time.perf_counter()

    try:
        body = json.dumps(message).encode("utf-8")
        properties = pika.BasicProperties(
            content_type="application/json",
            delivery_mode=1,  # transient
            message_id=message_id,
            timestamp=int(time.time()),
        )

        publish_channel.basic_publish(
            exchange="",
            routing_key=target_queue,
            body=body,
            properties=properties,
            mandatory=True
        )

        if not event["event"].wait(timeout=timeout_seconds):
            raise TimeoutError("Application ACK timeout")

        elapsed_ms = (event["received_perf"] - start) * 1000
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

    credentials = pika.PlainCredentials(AMQP_USER, AMQP_PASS)
    parameters = pika.ConnectionParameters(
        host=AMQP_HOST,
        port=AMQP_PORT,
        virtual_host="/",
        credentials=credentials,
        heartbeat=60
    )

    connection = pika.BlockingConnection(parameters)
    publish_channel = connection.channel()
    publish_channel.queue_declare(queue=DELIVERY_QUEUE, durable=False)
    publish_channel.queue_declare(queue=ACK_QUEUE, durable=False)

    # Enable publisher confirms
    publish_channel.confirm_delivery()

    # Separate connection/thread for consuming ACKs to avoid blocking publish channel
    ack_conn = pika.BlockingConnection(parameters)
    ack_channel = ack_conn.channel()
    ack_channel.queue_declare(queue=ACK_QUEUE, durable=False)
    ack_channel.basic_consume(queue=ACK_QUEUE, on_message_callback=on_ack_received, auto_ack=False)

    ack_thread = threading.Thread(target=ack_channel.start_consuming, daemon=True)
    ack_thread.start()

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[BROKER],
        group_id=GROUP,
        enable_auto_commit=False,
        auto_offset_reset="latest",
        max_poll_records=1,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    print("AMQP delivery worker started.", flush=True)
    print("Kafka topic:", TOPIC, flush=True)
    print("Consumer group:", GROUP, flush=True)
    print("Delivery queue:", DELIVERY_QUEUE, flush=True)
    print("ACK queue:", ACK_QUEUE, flush=True)

    processed = 0
    deadline = time.monotonic() + wait_seconds

    try:
        while processed < max_messages and time.monotonic() < deadline:
            batches = consumer.poll(timeout_ms=1000, max_records=1)

            for records in batches.values():
                for record in records:
                    record_id = f"{record.topic}:{record.partition}:{record.offset}"

                    tp = TopicPartition(record.topic, record.partition)
                    consumer.commit({
                        tp: OffsetAndMetadata(record.offset, "")
                    })

                    result = process_kafka_record(
                        record.value, policies, record_id=record_id
                    )
                    message = result["enriched_message"]
                    message_id = message["message_id"]

                    delivery_confirmed = False
                    try:
                        send_timestamp = utc_now()

                        integration.collector.record_event(
                            message_id=message_id,
                            event_type="SEND_ATTEMPT",
                            timestamp=send_timestamp,
                            metadata={
                                "transport": "AMQP",
                                "record_id": record_id,
                            },
                        )

                        ack, elapsed_ms, ack_timestamp = send_amqp(
                            publish_channel, message
                        )

                        delivery_confirmed = True

                        delivery_result = DeliveryResult(
                            message_id=message_id,
                            protocol="AMQP",
                            gateway=f"{AMQP_HOST}:{AMQP_PORT}",
                            status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
                            latency_ms=round(elapsed_ms, 3),
                            ack_type=AckType.APPLICATION,
                            retry_count=0,
                            details={
                                "measurement": "amqp_publish_to_application_ack",
                                "broker_confirm_received": True,
                                "delivery_mode": 1,
                                "receiver_ack_id": ack.get("ack_id"),
                                "receiver_ack_timestamp": ack.get("acknowledged_at"),
                                "record_id": record_id,
                            },
                        )

                        integration.record_delivery_event(
                            message,
                            message_id,
                            "ACK_RECEIVED",
                            timestamp=ack_timestamp,
                            metadata={
                                "transport": "AMQP",
                                "amqp_application_round_trip_ms": round(elapsed_ms, 3),
                                "receiver_ack_id": ack.get("ack_id"),
                                "receiver_ack_timestamp": ack.get("acknowledged_at"),
                                "delivery_result": delivery_result.to_dict(),
                            },
                        )

                        consumer.commit()
                        processed += 1

                        print(
                            f"DELIVERED: {message_id} | "
                            f"AMQP application ACK | {elapsed_ms:.3f} ms",
                            flush=True
                        )

                        print(
                            "COMMON RESULT:",
                            delivery_result.to_dict(),
                            flush=True
                        )

                    except Exception as exc:
                        if delivery_confirmed:
                            print("POST-ACK BOOKKEEPING ERROR:", exc)
                            raise
                        failure_result = make_failure_result(
                            protocol="AMQP",
                            message_id=message_id,
                            error_message=str(exc),
                            status=classify_exception_status(exc),
                            gateway=f"{AMQP_HOST}:{AMQP_PORT}",
                            details={
                                "measurement": "amqp_publish_to_application_ack",
                                "record_id": record_id,
                            },
                        )
                        integration.record_delivery_event(
                            message,
                            message_id,
                            "DELIVERY_FAILED",
                            error=str(exc),
                            metadata={
                                "transport": "AMQP",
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
        try:
            ack_channel.stop_consuming()
            ack_conn.close()
            connection.close()
        except Exception:
            pass


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-messages", type=int, default=1)
    parser.add_argument("--wait-seconds", type=int, default=120)
    args = parser.parse_args()

    if args.max_messages < 1 or args.wait_seconds < 1:
        parser.error("Arguments must be positive")

    run(args.max_messages, args.wait_seconds)
