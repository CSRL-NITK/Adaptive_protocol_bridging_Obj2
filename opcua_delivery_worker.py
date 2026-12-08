import argparse
import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from asyncua import Client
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

logging.getLogger("asyncua").setLevel(logging.WARNING)

BROKER = "192.168.0.21:9092"
TOPIC = "city.telemetry.semantic"
OPCUA_ENDPOINT = "opc.tcp://127.0.0.1:14840/freeopcua/server/"
NAMESPACE_URI = "http://objective2.telemetry.org"
GROUP = "objective2-opcua-baseline-100"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


async def send_opcua_request(client, idx, message, timeout_s=5.0):
    body_str = json.dumps(message)
    start = time.perf_counter()

    async def _call():
        target_obj = await client.nodes.root.get_child(["0:Objects", f"{idx}:TargetReceiver"])
        res_str = await target_obj.call_method(f"{idx}:Deliver", body_str)
        return json.loads(res_str)

    result = await asyncio.wait_for(_call(), timeout=timeout_s)
    ack_timestamp = utc_now()
    elapsed_ms = (time.perf_counter() - start) * 1000

    if not result.get("acknowledged"):
        raise RuntimeError(f"Receiver did not acknowledge: {result}")
    if result.get("message_id") != message["message_id"]:
        raise RuntimeError("ACK message_id does not match sent message")

    return result, elapsed_ms, ack_timestamp


async def run_worker(max_messages, wait_seconds):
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

    print(f"Waiting for new Kafka records on {TOPIC}...", flush=True)
    print(f"OPC UA Endpoint: {OPCUA_ENDPOINT}", flush=True)
    print(f"Consumer group: {GROUP}", flush=True)

    processed = 0

    async with Client(url=OPCUA_ENDPOINT) as client:
        idx = await client.get_namespace_index(NAMESPACE_URI)
        print(f"Connected to OPC UA server. Namespace index: {idx}", flush=True)

        try:
            while processed < max_messages:
                records = consumer.poll(timeout_ms=wait_seconds * 1000, max_records=1)

                if not records:
                    print(f"Timeout: No Kafka records received within {wait_seconds}s.", flush=True)
                    break

                for tp, batch in records.items():
                    for record in batch:
                        record_id = f"{record.topic}:{record.partition}:{record.offset}"
                        tp_obj = TopicPartition(record.topic, record.partition)
                        consumer.commit({
                            tp_obj: OffsetAndMetadata(record.offset, "")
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
                                    "transport": "OPCUA",
                                    "record_id": record_id,
                                },
                            )

                            ack, elapsed_ms, ack_timestamp = await send_opcua_request(
                                client, idx, message, timeout_s=5.0
                            )
                            delivery_confirmed = True

                            delivery_result = DeliveryResult(
                                message_id=message_id,
                                protocol="OPCUA",
                                gateway=OPCUA_ENDPOINT,
                                status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
                                latency_ms=round(elapsed_ms, 3),
                                ack_type=AckType.APPLICATION,
                                retry_count=0,
                                details={
                                    "measurement": "opcua_rpc_method_deliver_to_application_ack",
                                    "receiver_ack_id": ack.get("ack_id"),
                                    "receiver_ack_timestamp": ack.get("acknowledged_at"),
                                    "record_id": record_id,
                                },
                            )

                            # Update delivery history and State Observer after ACK
                            integration.record_delivery_event(
                                message,
                                message_id,
                                "ACK_RECEIVED",
                                timestamp=ack_timestamp,
                                metadata={
                                    "transport": "OPCUA",
                                    "opcua_round_trip_ms": round(elapsed_ms, 3),
                                    "receiver_ack_id": ack.get("ack_id"),
                                    "receiver_ack_timestamp": ack.get("acknowledged_at"),
                                    "delivery_result": delivery_result.to_dict(),
                                },
                            )

                            consumer.commit()
                            processed += 1
                            print(
                                f"DELIVERED: {message_id} | "
                                f"OPC UA ACK received | {elapsed_ms:.3f} ms",
                                flush=True
                            )
                            print("COMMON RESULT:", delivery_result.to_dict(), flush=True)

                        except Exception as exc:
                            if delivery_confirmed:
                                print("POST-ACK BOOKKEEPING ERROR:", exc, flush=True)
                                raise
                            failure_result = make_failure_result(
                                protocol="OPCUA",
                                message_id=message_id,
                                error_message=str(exc),
                                status=classify_exception_status(exc),
                                gateway=OPCUA_ENDPOINT,
                                details={
                                    "measurement": "opcua_rpc_method_deliver_to_application_ack",
                                    "record_id": record_id,
                                },
                            )
                            integration.record_delivery_event(
                                message,
                                message_id,
                                "DELIVERY_FAILED",
                                error=str(exc),
                                metadata={
                                    "transport": "OPCUA",
                                    "record_id": record_id,
                                    "delivery_result": failure_result.to_dict(),
                                },
                            )
                            print("COMMON FAILURE RESULT:", failure_result.to_dict(), flush=True)
                            print(f"DELIVERY FAILED: {message_id}: {exc}", flush=True)
                            raise

            print(f"Worker finished. Successfully delivered: {processed}", flush=True)

        finally:
            consumer.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--max-messages", type=int, default=1)
    parser.add_argument("--wait-seconds", type=int, default=120)
    args = parser.parse_args()

    if args.max_messages < 1 or args.wait_seconds < 1:
        parser.error("max-messages and wait-seconds must be positive")

    asyncio.run(run_worker(args.max_messages, args.wait_seconds))


if __name__ == "__main__":
    main()
