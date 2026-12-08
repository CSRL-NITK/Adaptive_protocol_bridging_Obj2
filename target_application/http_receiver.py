import json
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

HOST = "127.0.0.1"
PORT = 18080

BASE_DIR = Path(__file__).resolve().parent.parent
RECEIVED_LOG = BASE_DIR / "logs" / "target_receiver" / "received_messages.jsonl"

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


class TargetApplicationHandler(BaseHTTPRequestHandler):

    def send_json(self, status_code, response):
        body = json.dumps(response).encode("utf-8")
        self.send_response(status_code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path == "/health":
            self.send_json(200, {
                "application": "Objective2-Isolated-Target",
                "status": "RUNNING",
                "received_messages": len(received_ids),
                "timestamp": utc_now()
            })
        else:
            self.send_json(404, {"error": "Endpoint not found"})

    def do_POST(self):
        if self.path != "/deliver":
            self.send_json(404, {"error": "Endpoint not found"})
            return

        try:
            content_length = int(self.headers.get("Content-Length", "0"))

            if content_length <= 0 or content_length > 1_000_000:
                self.send_json(400, {"error": "Invalid payload size"})
                return

            raw_body = self.rfile.read(content_length)
            message = json.loads(raw_body.decode("utf-8"))

            if not isinstance(message, dict):
                self.send_json(400, {"error": "Message must be a JSON object"})
                return

            message_id = message.get("message_id")
            canonical = message.get("canonical_message")
            qos = message.get("qos")

            if not isinstance(message_id, str) or not message_id.strip():
                self.send_json(400, {"error": "Missing message_id"})
                return

            if not isinstance(canonical, dict) or not isinstance(qos, dict):
                self.send_json(400, {
                    "error": "Expected canonical_message and qos objects"
                })
                return

            if message_id in received_ids:
                self.send_json(200, {
                    "acknowledged": True,
                    "message_id": message_id,
                    "status": "ALREADY_RECEIVED",
                    "ack_id": str(uuid.uuid4()),
                    "acknowledged_at": utc_now()
                })
                return

            record = {
                "message_id": message_id,
                "received_at": utc_now(),
                "transport": "HTTP",
                "payload": message
            }

            with RECEIVED_LOG.open("a", encoding="utf-8") as file:
                file.write(json.dumps(record) + "\n")
                file.flush()

            received_ids.add(message_id)

            self.send_json(200, {
                "acknowledged": True,
                "message_id": message_id,
                "status": "RECEIVED_AND_STORED",
                "ack_id": str(uuid.uuid4()),
                "acknowledged_at": utc_now()
            })

        except json.JSONDecodeError:
            self.send_json(400, {"error": "Invalid JSON"})
        except Exception as exc:
            self.send_json(500, {
                "acknowledged": False,
                "error": str(exc)
            })

    def log_message(self, format_string, *args):
        print(f"[HTTP RECEIVER] {format_string % args}", flush=True)


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="Objective 2 HTTP Target Receiver")
    parser.add_argument("--host", default="0.0.0.0", help="Host IP to bind (default: 0.0.0.0)")
    parser.add_argument("--port", type=int, default=18080, help="Port to listen (default: 18080)")
    args = parser.parse_args()

    RECEIVED_LOG.parent.mkdir(parents=True, exist_ok=True)
    load_existing_messages()

    server = ThreadingHTTPServer((args.host, args.port), TargetApplicationHandler)

    print("Objective 2 target application started.", flush=True)
    print(f"Listening: http://{args.host}:{args.port}", flush=True)
    print(f"POST endpoint: http://{args.host}:{args.port}/deliver", flush=True)
    print(f"Health endpoint: http://{args.host}:{args.port}/health", flush=True)
    print(f"Received-message log: {RECEIVED_LOG}", flush=True)

    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("Target application stopping.", flush=True)
    finally:
        server.server_close()
