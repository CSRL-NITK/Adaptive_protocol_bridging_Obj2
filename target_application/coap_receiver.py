import asyncio
import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

import aiocoap
import aiocoap.resource as resource

HOST = "127.0.0.1"
PORT = 15683

BASE_DIR = Path(__file__).resolve().parent.parent
RECEIVED_LOG = BASE_DIR / "logs" / "target_receiver" / "coap_received_messages.jsonl"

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


class DeliverResource(resource.Resource):
    async def render_post(self, request):
        try:
            raw_body = request.payload.decode("utf-8")
            if not raw_body or len(raw_body) > 1_000_000:
                err_resp = {"error": "Invalid payload size"}
                return aiocoap.Message(
                    code=aiocoap.BAD_REQUEST,
                    payload=json.dumps(err_resp).encode("utf-8")
                )

            message = json.loads(raw_body)
            if not isinstance(message, dict):
                return aiocoap.Message(
                    code=aiocoap.BAD_REQUEST,
                    payload=json.dumps({"error": "Message must be a JSON object"}).encode("utf-8")
                )

            message_id = message.get("message_id")
            canonical = message.get("canonical_message")
            qos = message.get("qos")

            if not isinstance(message_id, str) or not message_id.strip():
                return aiocoap.Message(
                    code=aiocoap.BAD_REQUEST,
                    payload=json.dumps({"error": "Missing message_id"}).encode("utf-8")
                )

            if not isinstance(canonical, dict) or not isinstance(qos, dict):
                return aiocoap.Message(
                    code=aiocoap.BAD_REQUEST,
                    payload=json.dumps({"error": "Expected canonical_message and qos objects"}).encode("utf-8")
                )

            if message_id in received_ids:
                ack = {
                    "acknowledged": True,
                    "message_id": message_id,
                    "status": "ALREADY_RECEIVED",
                    "ack_id": str(uuid.uuid4()),
                    "acknowledged_at": utc_now()
                }
                return aiocoap.Message(
                    code=aiocoap.CHANGED,
                    payload=json.dumps(ack).encode("utf-8")
                )

            record = {
                "message_id": message_id,
                "received_at": utc_now(),
                "transport": "COAP",
                "payload": message
            }

            RECEIVED_LOG.parent.mkdir(parents=True, exist_ok=True)
            with RECEIVED_LOG.open("a", encoding="utf-8") as file:
                file.write(json.dumps(record) + "\n")
                file.flush()

            received_ids.add(message_id)

            ack = {
                "acknowledged": True,
                "message_id": message_id,
                "status": "RECEIVED_AND_STORED",
                "ack_id": str(uuid.uuid4()),
                "acknowledged_at": utc_now()
            }
            return aiocoap.Message(
                code=aiocoap.CHANGED,
                payload=json.dumps(ack).encode("utf-8")
            )

        except json.JSONDecodeError:
            return aiocoap.Message(
                code=aiocoap.BAD_REQUEST,
                payload=json.dumps({"error": "Invalid JSON"}).encode("utf-8")
            )
        except Exception as exc:
            return aiocoap.Message(
                code=aiocoap.INTERNAL_SERVER_ERROR,
                payload=json.dumps({"acknowledged": False, "error": str(exc)}).encode("utf-8")
            )


class HealthResource(resource.Resource):
    async def render_get(self, request):
        resp = {
            "application": "Objective2-Isolated-Target-CoAP",
            "status": "RUNNING",
            "received_messages": len(received_ids),
            "timestamp": utc_now()
        }
        return aiocoap.Message(
            code=aiocoap.CONTENT,
            payload=json.dumps(resp).encode("utf-8")
        )


async def main():
    RECEIVED_LOG.parent.mkdir(parents=True, exist_ok=True)
    load_existing_messages()

    root = resource.Site()
    root.add_resource(["deliver"], DeliverResource())
    root.add_resource(["health"], HealthResource())

    server_context = await aiocoap.Context.create_server_context(root, bind=(HOST, PORT))

    print("Objective 2 CoAP target receiver started.", flush=True)
    print(f"Listening: coap://{HOST}:{PORT}", flush=True)
    print(f"POST endpoint: coap://{HOST}:{PORT}/deliver", flush=True)
    print(f"Health endpoint: coap://{HOST}:{PORT}/health", flush=True)
    print(f"Received-message log: {RECEIVED_LOG}", flush=True)

    try:
        await asyncio.get_running_loop().create_future()
    except (asyncio.CancelledError, KeyboardInterrupt):
        print("CoAP target receiver stopping.", flush=True)
    finally:
        await server_context.shutdown()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("Stopped.", flush=True)
