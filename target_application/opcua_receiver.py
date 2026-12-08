import asyncio
import json
import logging
import uuid
from datetime import datetime, timezone
from pathlib import Path

from asyncua import Server, ua
from asyncua.common.methods import uamethod

logging.getLogger("asyncua").setLevel(logging.WARNING)

HOST = "127.0.0.1"
PORT = 14840
ENDPOINT = f"opc.tcp://{HOST}:{PORT}/freeopcua/server/"
SERVER_NAME = "Objective2-OPCUA-Target-Receiver"
NAMESPACE_URI = "http://objective2.telemetry.org"

BASE_DIR = Path(__file__).resolve().parent.parent
RECEIVED_LOG = BASE_DIR / "logs" / "target_receiver" / "opcua_received_messages.jsonl"

received_ids = set()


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


@uamethod
def deliver_message(parent, payload_str):
    try:
        if not payload_str or len(payload_str) > 1_000_000:
            return json.dumps({"acknowledged": False, "error": "Invalid payload size"})

        message = json.loads(payload_str)
        if not isinstance(message, dict):
            return json.dumps({"acknowledged": False, "error": "Payload must be a JSON object"})

        message_id = message.get("message_id")
        canonical = message.get("canonical_message")
        qos = message.get("qos")

        if not isinstance(message_id, str) or not message_id.strip():
            return json.dumps({"acknowledged": False, "error": "Missing message_id"})

        if not isinstance(canonical, dict) or not isinstance(qos, dict):
            return json.dumps({
                "acknowledged": False,
                "error": "Expected canonical_message and qos objects"
            })

        if message_id in received_ids:
            return json.dumps({
                "acknowledged": True,
                "message_id": message_id,
                "status": "ALREADY_RECEIVED",
                "ack_id": str(uuid.uuid4()),
                "acknowledged_at": utc_now()
            })

        record = {
            "message_id": message_id,
            "received_at": utc_now(),
            "transport": "OPCUA",
            "payload": message
        }

        RECEIVED_LOG.parent.mkdir(parents=True, exist_ok=True)
        with RECEIVED_LOG.open("a", encoding="utf-8") as file:
            file.write(json.dumps(record) + "\n")
            file.flush()

        received_ids.add(message_id)

        return json.dumps({
            "acknowledged": True,
            "message_id": message_id,
            "status": "RECEIVED_AND_STORED",
            "ack_id": str(uuid.uuid4()),
            "acknowledged_at": utc_now()
        })

    except json.JSONDecodeError:
        return json.dumps({"acknowledged": False, "error": "Invalid JSON"})
    except Exception as exc:
        return json.dumps({"acknowledged": False, "error": str(exc)})


async def main():
    RECEIVED_LOG.parent.mkdir(parents=True, exist_ok=True)
    load_existing_messages()

    server = Server()
    await server.init()
    server.set_endpoint(ENDPOINT)
    server.set_server_name(SERVER_NAME)

    idx = await server.register_namespace(NAMESPACE_URI)
    objects = server.nodes.objects

    target_obj = await objects.add_object(idx, "TargetReceiver")

    inarg = ua.Argument()
    inarg.Name = "Payload"
    inarg.DataType = ua.NodeId(ua.ObjectIds.String)
    inarg.ValueRank = -1
    inarg.ArrayDimensions = []
    inarg.Description = ua.LocalizedText("JSON payload string")

    outarg = ua.Argument()
    outarg.Name = "Ack"
    outarg.DataType = ua.NodeId(ua.ObjectIds.String)
    outarg.ValueRank = -1
    outarg.ArrayDimensions = []
    outarg.Description = ua.LocalizedText("JSON ACK string")

    await target_obj.add_method(idx, "Deliver", deliver_message, [inarg], [outarg])

    print("Objective 2 OPC UA target receiver starting...", flush=True)
    print(f"Endpoint: {ENDPOINT}", flush=True)
    print(f"Namespace: {NAMESPACE_URI} (idx={idx})", flush=True)
    print(f"Storage: {RECEIVED_LOG}", flush=True)

    async with server:
        print("Objective 2 OPC UA target receiver is RUNNING.", flush=True)
        try:
            await asyncio.get_running_loop().create_future()
        except (asyncio.CancelledError, KeyboardInterrupt):
            print("OPC UA receiver stopping.", flush=True)


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Stopped.", flush=True)
