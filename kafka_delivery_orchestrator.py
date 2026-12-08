import argparse
import json
import time
import uuid
import threading
from datetime import datetime, timezone

import pika

from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata

from kafka_adapter import process_kafka_record
from qos_module import load_policies
from delivery_state_integration import DeliveryStateIntegration
from delivery_result import DeliveryResult, make_failure_result

import http_delivery_worker as http_worker
import mqtt_delivery_worker as mqtt_worker
import amqp_delivery_worker as amqp_worker

BROKER = ["192.168.0.21:9092"]
TOPIC = "objective2.pipeline.test"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def create_mqtt_client():
    import paho.mqtt.client as mqtt

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id=f"objective2-orchestrator-{uuid.uuid4().hex[:8]}",
        protocol=mqtt.MQTTv311,
    )

    client.on_connect = mqtt_worker.on_connect
    client.on_message = mqtt_worker.on_message

    client.connect(
        mqtt_worker.MQTT_HOST,
        mqtt_worker.MQTT_PORT,
        keepalive=60,
    )
    client.loop_start()

    if not mqtt_worker.connected.wait(timeout=10):
        client.loop_stop()
        raise TimeoutError("MQTT connection to isolated broker failed")

    return client


def create_amqp_connections():
    credentials = pika.PlainCredentials(
        amqp_worker.AMQP_USER,
        amqp_worker.AMQP_PASS,
    )
    parameters = pika.ConnectionParameters(
        host=amqp_worker.AMQP_HOST,
        port=amqp_worker.AMQP_PORT,
        virtual_host="/",
        credentials=credentials,
        heartbeat=60,
    )

    publish_connection = pika.BlockingConnection(parameters)
    publish_channel = publish_connection.channel()

    publish_channel.queue_declare(
        queue=amqp_worker.DELIVERY_QUEUE,
        durable=False,
    )
    publish_channel.queue_declare(
        queue=amqp_worker.ACK_QUEUE,
        durable=False,
    )
    publish_channel.confirm_delivery()

    ack_connection = pika.BlockingConnection(parameters)
    ack_channel = ack_connection.channel()
    ack_channel.queue_declare(
        queue=amqp_worker.ACK_QUEUE,
        durable=False,
    )
    ack_channel.basic_consume(
        queue=amqp_worker.ACK_QUEUE,
        on_message_callback=amqp_worker.on_ack_received,
        auto_ack=False,
    )

    ack_ready = threading.Event()

    ack_thread = threading.Thread(
        target=ack_channel.start_consuming,
        daemon=True,
    )
    ack_thread.start()

    # The basic_consume call above has completed its broker handshake.
    # Schedule readiness through Pika's thread-safe callback mechanism.
    ack_connection.add_callback_threadsafe(ack_ready.set)

    if not ack_ready.wait(timeout=5):
        try:
            ack_connection.add_callback_threadsafe(
                ack_channel.stop_consuming
            )
        except Exception:
            pass
        ack_thread.join(timeout=2)
        raise TimeoutError("AMQP ACK listener did not become ready")

    return (
        publish_connection,
        publish_channel,
        ack_connection,
        ack_channel,
        ack_thread,
    )


def close_amqp_connections(amqp_resources):
    if amqp_resources is None:
        return

    publish_connection, _, ack_connection, ack_channel, ack_thread = (
        amqp_resources
    )

    try:
        if ack_connection.is_open:
            ack_connection.add_callback_threadsafe(
                ack_channel.stop_consuming
            )
    except Exception as exc:
        print("AMQP ACK listener shutdown warning:", repr(exc), flush=True)

    ack_thread.join(timeout=5)

    try:
        if ack_connection.is_open:
            ack_connection.close()
    except Exception as exc:
        print("AMQP ACK connection cleanup warning:", repr(exc), flush=True)

    try:
        if publish_connection.is_open:
            publish_connection.close()
    except Exception as exc:
        print("AMQP publisher cleanup warning:", repr(exc), flush=True)


def run(protocol, max_messages, wait_seconds, topic=TOPIC, offset_reset='earliest', consumer_group=None):
    protocol = protocol.upper()

    if protocol not in ("HTTP", "MQTT", "AMQP"):
        raise ValueError(f"Unsupported delivery protocol: {protocol}")

    policies = load_policies("qos_policies.json")
    integration = DeliveryStateIntegration()

    group = consumer_group or f"objective2-e2e-{protocol.lower()}"

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=BROKER,
        group_id=group,
        enable_auto_commit=False,
        auto_offset_reset=offset_reset,
        max_poll_records=1,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    mqtt_client = None
    amqp_resources = None

    if protocol == "MQTT":
        mqtt_client = create_mqtt_client()
    elif protocol == "AMQP":
        amqp_resources = create_amqp_connections()

    processed = 0
    deadline = time.monotonic() + wait_seconds

    print("Objective 2 Kafka delivery orchestrator started")
    print("Topic:", topic)
    print("Offset policy:", offset_reset)
    print("Protocol:", protocol)
    print("Consumer group:", group)

    try:
        while processed < max_messages and time.monotonic() < deadline:
            batches = consumer.poll(timeout_ms=1000, max_records=1)

            for records in batches.values():
                for record in records:
                    record_id = (
                        f"{record.topic}:{record.partition}:{record.offset}"
                    )

                    result = process_kafka_record(
                        record.value,
                        policies,
                        record_id=record_id,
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
                                "transport": protocol,
                                "record_id": record_id,
                                "orchestrator": True,
                            },
                        )

                        if protocol == "HTTP":
                            ack, elapsed_ms, ack_timestamp = (
                                http_worker.send_http(message)
                            )
                        elif protocol == "MQTT":
                            ack, elapsed_ms, ack_timestamp = (
                                mqtt_worker.send_mqtt(
                                    mqtt_client,
                                    message,
                                )
                            )
                        elif protocol == "AMQP":
                            ack, elapsed_ms, ack_timestamp = (
                                amqp_worker.send_amqp(
                                    amqp_resources[1],
                                    message,
                                )
                            )
                        else:
                            raise ValueError(
                                f"Unsupported delivery protocol: {protocol}"
                            )

                        delivery_confirmed = True

                        delivery_result = DeliveryResult(
                            message_id=message_id,
                            protocol=protocol,
                            success=True,
                            ack_received=True,
                            ack_type="APPLICATION",
                            latency_ms=round(elapsed_ms, 3),
                            attempt_count=1,
                            status="DELIVERED",
                            metadata={
                                "measurement": {
                                    "HTTP": "http_request_to_application_response",
                                    "MQTT": "mqtt_publish_to_application_ack",
                                    "AMQP": "amqp_publish_to_application_ack",
                                }[protocol],
                                "record_id": record_id,
                                "receiver_ack_id": ack.get("ack_id"),
                                "receiver_ack_timestamp": ack.get(
                                    "acknowledged_at"
                                ),
                                "broker_puback_received": (
                                    True if protocol == "MQTT" else None
                                ),
                                "amqp_publisher_confirm_enabled": (
                                    True if protocol == "AMQP" else None
                                ),
                            },
                        )

                        integration.record_delivery_event(
                            message,
                            message_id,
                            "ACK_RECEIVED",
                            timestamp=ack_timestamp,
                            metadata={
                                "transport": protocol,
                                "delivery_result": delivery_result.to_dict(),
                                "record_id": record_id,
                            },
                        )

                        # Commit the NEXT offset only after application ACK
                        # and successful delivery-event persistence.
                        tp = TopicPartition(record.topic, record.partition)
                        consumer.commit({
                            tp: OffsetAndMetadata(record.offset + 1, "")
                        })

                        processed += 1

                        print(
                            "DELIVERED:",
                            message_id,
                            protocol,
                            f"{elapsed_ms:.3f} ms",
                            flush=True,
                        )
                        print("RESULT:", delivery_result.to_dict(), flush=True)

                    except Exception as exc:
                        if delivery_confirmed:
                            print(
                                "POST-ACK BOOKKEEPING ERROR:",
                                repr(exc),
                                flush=True,
                            )
                            raise

                        failure = make_failure_result(
                            message_id,
                            protocol,
                            exc,
                            metadata={
                                "record_id": record_id,
                                "orchestrator": True,
                            },
                        )

                        integration.record_delivery_event(
                            message,
                            message_id,
                            "DELIVERY_FAILED",
                            error=str(exc),
                            metadata={
                                "transport": protocol,
                                "delivery_result": failure.to_dict(),
                                "record_id": record_id,
                            },
                        )

                        print("FAILURE:", failure.to_dict(), flush=True)
                        raise

                    if processed >= max_messages:
                        break

        print(f"Finished. Application deliveries confirmed: {processed}")

    finally:
        consumer.close()

        if mqtt_client is not None:
            mqtt_client.disconnect()
            mqtt_client.loop_stop()

        close_amqp_connections(amqp_resources)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--protocol",
        choices=("HTTP", "MQTT", "AMQP"),
        required=True,
    )
    parser.add_argument("--max-messages", type=int, default=1)
    parser.add_argument("--wait-seconds", type=int, default=60)
    parser.add_argument("--topic", default=TOPIC)
    parser.add_argument(
        "--offset-reset", choices=("earliest", "latest"),
        default="earliest",
    )
    parser.add_argument("--consumer-group", default=None)

    args = parser.parse_args()

    if args.max_messages < 1 or args.wait_seconds < 1:
        parser.error("Arguments must be positive")

    run(
        args.protocol,
        args.max_messages,
        args.wait_seconds,
        topic=args.topic,
        offset_reset=args.offset_reset,
        consumer_group=args.consumer_group,
    )
