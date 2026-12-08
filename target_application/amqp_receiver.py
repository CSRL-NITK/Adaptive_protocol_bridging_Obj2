import json
import uuid
import threading
from datetime import datetime, timezone
from pathlib import Path

import pika

HOST = "127.0.0.1"
PORT = 5672

DELIVERY_QUEUE = "objective2.deliver"
ACK_QUEUE = "objective2.ack"

BASE_DIR = Path(__file__).resolve().parent.parent
RECEIVED_LOG = (
    BASE_DIR / "logs" / "target_receiver" / "amqp_received_messages.jsonl"
)

received_ids = set()
lock = threading.Lock()


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def load_existing_messages():
    if not RECEIVED_LOG.exists():
        return

    with RECEIVED_LOG.open("r", encoding="utf-8") as file:
        for line in file:
            try:
                record = json.loads(line)
                received_ids.add(record["message_id"])
            except (json.JSONDecodeError, KeyError):
                continue


def publish_ack(channel, message_id, status):
    ack = {
        "acknowledged": True,
        "message_id": message_id,
        "status": status,
        "ack_id": str(uuid.uuid4()),
        "acknowledged_at": utc_now()
    }

    channel.queue_declare(queue=ACK_QUEUE, durable=False)
    channel.basic_publish(
        exchange="",
        routing_key=ACK_QUEUE,
        body=json.dumps(ack).encode("utf-8"),
        properties=pika.BasicProperties(content_type="application/json")
    )


def on_message(channel, method, properties, body):
    try:
        payload = json.loads(body.decode("utf-8"))

        if not isinstance(payload, dict):
            raise ValueError("Payload must be a JSON object")

        message_id = payload.get("message_id")
        canonical = payload.get("canonical_message")
        qos = payload.get("qos")

        if not isinstance(message_id, str) or not message_id.strip():
            raise ValueError("Missing message_id")

        if not isinstance(canonical, dict) or not isinstance(qos, dict):
            raise ValueError("Invalid canonical_message or qos")

        with lock:
            if message_id in received_ids:
                status = "ALREADY_RECEIVED"
            else:
                record = {
                    "message_id": message_id,
                    "received_at": utc_now(),
                    "transport": "AMQP",
                    "payload": payload
                }

                RECEIVED_LOG.parent.mkdir(parents=True, exist_ok=True)

                with RECEIVED_LOG.open("a", encoding="utf-8") as file:
                    file.write(json.dumps(record) + "\n")
                    file.flush()

                received_ids.add(message_id)
                status = "RECEIVED_AND_STORED"

        # Acknowledge AMQP broker receipt
        channel.basic_ack(delivery_tag=method.delivery_tag)

        # Publish end-to-end Application ACK
        publish_ack(channel, message_id, status)

        print(
            f"[AMQP RECEIVER] {message_id} | {status}",
            flush=True
        )

    except Exception as exc:
        print("[AMQP RECEIVER] Error:", str(exc), flush=True)
        channel.basic_nack(delivery_tag=method.delivery_tag, requeue=False)


if __name__ == "__main__":
    RECEIVED_LOG.parent.mkdir(parents=True, exist_ok=True)
    load_existing_messages()

    credentials = pika.PlainCredentials("guest", "guest")
    parameters = pika.ConnectionParameters(
        host=HOST,
        port=PORT,
        virtual_host="/",
        credentials=credentials,
        heartbeat=60
    )

    connection = pika.BlockingConnection(parameters)
    channel = connection.channel()

    channel.queue_declare(queue=DELIVERY_QUEUE, durable=False)
    channel.queue_declare(queue=ACK_QUEUE, durable=False)

    channel.basic_consume(
        queue=DELIVERY_QUEUE,
        on_message_callback=on_message,
        auto_ack=False
    )

    print("Objective 2 AMQP target receiver started.", flush=True)
    print("Broker:", f"{HOST}:{PORT}", flush=True)
    print("Delivery queue:", DELIVERY_QUEUE, flush=True)
    print("ACK queue:", ACK_QUEUE, flush=True)
    print("Storage:", RECEIVED_LOG, flush=True)

    try:
        channel.start_consuming()
    except KeyboardInterrupt:
        print("AMQP receiver stopping.", flush=True)
    finally:
        connection.close()
