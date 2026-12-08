import json
import uuid
import threading
from datetime import datetime, timezone
from pathlib import Path

import paho.mqtt.client as mqtt

HOST = "127.0.0.1"
PORT = 1886

DELIVERY_TOPIC = "objective2/deliver"
ACK_TOPIC = "objective2/ack"

BASE_DIR = Path(__file__).resolve().parent.parent
RECEIVED_LOG = (
    BASE_DIR / "logs" / "target_receiver" / "mqtt_received_messages.jsonl"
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


def publish_ack(client, message_id, status):
    ack = {
        "acknowledged": True,
        "message_id": message_id,
        "status": status,
        "ack_id": str(uuid.uuid4()),
        "acknowledged_at": utc_now()
    }

    result = client.publish(
        ACK_TOPIC,
        json.dumps(ack),
        qos=1
    )

    if result.rc != mqtt.MQTT_ERR_SUCCESS:
        print("ACK publish failed:", result.rc, flush=True)


def on_connect(client, userdata, flags, reason_code, properties):
    print("MQTT receiver connected:", reason_code, flush=True)

    if reason_code == 0:
        client.subscribe(DELIVERY_TOPIC, qos=1)
        print("Subscribed:", DELIVERY_TOPIC, flush=True)


def on_message(client, userdata, msg):
    try:
        payload = json.loads(msg.payload.decode("utf-8"))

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
                    "transport": "MQTT",
                    "payload": payload
                }

                RECEIVED_LOG.parent.mkdir(parents=True, exist_ok=True)

                with RECEIVED_LOG.open("a", encoding="utf-8") as file:
                    file.write(json.dumps(record) + "\n")
                    file.flush()

                received_ids.add(message_id)
                status = "RECEIVED_AND_STORED"

        publish_ack(client, message_id, status)

        print(
            f"[MQTT RECEIVER] {message_id} | {status}",
            flush=True
        )

    except Exception as exc:
        print("[MQTT RECEIVER] Error:", str(exc), flush=True)


if __name__ == "__main__":
    RECEIVED_LOG.parent.mkdir(parents=True, exist_ok=True)
    load_existing_messages()

    client = mqtt.Client(
        callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
        client_id="objective2-target-mqtt-receiver",
        protocol=mqtt.MQTTv311
    )

    client.on_connect = on_connect
    client.on_message = on_message

    client.connect(HOST, PORT, keepalive=60)

    print("Objective 2 MQTT target receiver started.", flush=True)
    print("Broker:", f"{HOST}:{PORT}", flush=True)
    print("Delivery topic:", DELIVERY_TOPIC, flush=True)
    print("ACK topic:", ACK_TOPIC, flush=True)
    print("Storage:", RECEIVED_LOG, flush=True)

    try:
        client.loop_forever()
    except KeyboardInterrupt:
        print("MQTT receiver stopping.", flush=True)
    finally:
        client.disconnect()
