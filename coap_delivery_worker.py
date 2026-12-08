import argparse
import asyncio
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

# Silence harmless aiocoap blockwise negotiation warnings
logging.getLogger("aiocoap.blockwise").setLevel(logging.ERROR)
logging.getLogger("aiocoap").setLevel(logging.ERROR)

import aiocoap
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
COAP_URI = "coap://127.0.0.1:15683/deliver"
GROUP = "objective2-coap-baseline-100"


def utc_now():
    return datetime.now(timezone.utc).isoformat()


async def send_coap_request(client_context, uri, message, timeout_s=5.0):
    body = json.dumps(message).encode("utf-8")
    request = aiocoap.Message(
        code=aiocoap.POST,
        uri=uri,
        payload=body
    )

    start = time.perf_counter()
    response = await asyncio.wait_for(
        client_context.request(request, handle_blockwise=False).response,
        timeout=timeout_s
    )
    ack_timestamp = utc_now()
    elapsed_ms = (time.perf_counter() - start) * 1000

    if not response.code.is_successful():
        raise RuntimeError(f"CoAP error code: {response.code}")

    result = json.loads(response.payload.decode("utf-8"))

    if not result.get("acknowledged"):
        raise RuntimeError(f"Receiver did not acknowledge: {result}")
    
    ack_mid = result.get("message_id")
    if ack_mid and ack_mid != message["message_id"]:
        raise RuntimeError(f"ACK message_id mismatch: {ack_mid} != {message['message_id']}")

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

    client_context = await aiocoap.Context.create_client_context()

    print(f"Waiting for new Kafka records on {TOPIC}...", flush=True)
    print(f"CoAP receiver: {COAP_URI}", flush=True)
    print(f"Consumer group: {GROUP}", flush=True)

    processed = 0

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
                                "transport": "COAP",
                                "record_id": record_id,
                            },
                        )

                        ack, elapsed_ms, ack_timestamp = await send_coap_request(
                            client_context, COAP_URI, message, timeout_s=5.0
                        )
                        delivery_confirmed = True

                        delivery_result = DeliveryResult(
                            message_id=message_id,
                            protocol="COAP",
                            gateway=COAP_URI,
                            status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
                            latency_ms=round(elapsed_ms, 3),
                            ack_type=AckType.APPLICATION,
                            retry_count=0,
                            details={
                                "measurement": "coap_confirmable_request_to_application_ack",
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
                                "transport": "COAP",
                                "coap_round_trip_ms": round(elapsed_ms, 3),
                                "receiver_ack_id": ack.get("ack_id"),
                                "receiver_ack_timestamp": ack.get("acknowledged_at"),
                                "delivery_result": delivery_result.to_dict(),
                            },
                        )

                        consumer.commit()
                        processed += 1
                        print(
                            f"DELIVERED: {message_id} | "
                            f"CoAP ACK received | {elapsed_ms:.3f} ms",
                            flush=True
                        )
                        print("COMMON RESULT:", delivery_result.to_dict(), flush=True)

                    except Exception as exc:
                        if delivery_confirmed:
                            print("POST-ACK BOOKKEEPING ERROR:", exc, flush=True)
                            raise
                        failure_result = make_failure_result(
                            protocol="COAP",
                            message_id=message_id,
                            error_message=str(exc),
                            status=classify_exception_status(exc),
                            gateway=COAP_URI,
                            details={
                                "measurement": "coap_confirmable_request_to_application_ack",
                                "record_id": record_id,
                            },
                        )
                        integration.record_delivery_event(
                            message,
                            message_id,
                            "DELIVERY_FAILED",
                            error=str(exc),
                            metadata={
                                "transport": "COAP",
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
        await client_context.shutdown()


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
