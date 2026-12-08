"""Unified Multi-Protocol Target Receiver for Objective 2 (Path 1 and Path 2 Destinations).

Identical application binary deployed on both Laptop 1 (PATH1: 10.42.0.96) and
Laptop 2 (PATH2: 10.43.0.91). Listens concurrently across:
  - HTTP:   0.0.0.0:18080 (REST JSON /deliver and /health)
  - CoAP:   0.0.0.0:5683  (UDP RFC 7252 /deliver with message_id + attempt_id ACK)
  - OPC UA: 0.0.0.0:4840  (AsyncUA Deliver method + TCP handshake fallback)
  - MQTT:   Subscribes to path-isolated topic + shared topic on configured broker
  - AMQP:   Consumes from path-isolated queue on configured RabbitMQ broker

Supports strict message_id deduplication (advertising deduplication_supported=True
on /health) and optional --no-dedup mode for safety-ablation experiments.
"""

import argparse
import asyncio
import json
import os
import socket
import threading
import time
import uuid
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any, Dict, Optional, Set, Tuple

HTTP_PORT = 18080
COAP_PORT = 5683
OPCUA_PORT = 4840

_SCRIPT_DIR = Path(__file__).resolve().parent
BASE_DIR = _SCRIPT_DIR.parent if _SCRIPT_DIR.name == "target_application" else _SCRIPT_DIR
LOG_DIR = BASE_DIR / "logs" / "target_receiver"
LOG_DIR.mkdir(parents=True, exist_ok=True)
RECEIVED_LOG = LOG_DIR / "unified_received_messages.jsonl"

received_lock = threading.Lock()
received_ids: Set[str] = set()
duplicates_suppressed = 0
DEDUP_ENABLED = True
PATH_ID = "PATH1"
BROKER_HOST = "192.168.0.21"
MQTT_PORT = 1883
AMQP_PORT = 5672
AMQP_USER = os.environ.get("AMQP_USER", "admin")
AMQP_PASS = os.environ.get("AMQP_PASS", "admin")


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def detect_path_id() -> str:
    """Auto-detect PATH1 (10.42.*) vs PATH2 (10.43.*) from local interface IP."""
    try:
        hostname_ips = socket.gethostbyname_ex(socket.gethostname())[2]
        for ip in hostname_ips:
            if ip.startswith("10.42."):
                return "PATH1"
            if ip.startswith("10.43."):
                return "PATH2"
        # Probe outbound route interface IP without sending packets
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.connect((BROKER_HOST, 9092))
            local_ip = s.getsockname()[0]
            if local_ip.startswith("10.42."):
                return "PATH1"
            if local_ip.startswith("10.43."):
                return "PATH2"
    except Exception:
        pass
    return "PATH1"


def load_existing_messages() -> None:
    if not RECEIVED_LOG.exists():
        return
    with RECEIVED_LOG.open("r", encoding="utf-8") as f:
        for line in f:
            try:
                rec = json.loads(line)
                mid = rec.get("message_id")
                if isinstance(mid, str) and mid:
                    received_ids.add(mid)
            except Exception:
                continue


def record_and_ack(protocol: str, message: Dict[str, Any], fallback_mid: Optional[str] = None) -> Dict[str, Any]:
    """Process one received payload with optional deduplication and return standardized ACK."""
    global duplicates_suppressed
    msg_id = str(message.get("message_id") or fallback_mid or f"{protocol.lower()}_{uuid.uuid4().hex[:8]}")
    attempt_id = message.get("attempt_id")

    with received_lock:
        is_duplicate = DEDUP_ENABLED and (msg_id in received_ids)
        if is_duplicate:
            duplicates_suppressed += 1
            status = "ALREADY_RECEIVED"
        else:
            received_ids.add(msg_id)
            status = "RECEIVED_AND_STORED"
            entry = {
                "path_id": PATH_ID,
                "protocol": protocol,
                "message_id": msg_id,
                "attempt_id": attempt_id,
                "received_at": utc_now(),
                "payload_preview": str(message)[:250],
            }
            with RECEIVED_LOG.open("a", encoding="utf-8") as f:
                f.write(json.dumps(entry, default=str) + "\n")
                f.flush()

    tag = "DEDUP-ACK" if is_duplicate else "STORED-ACK"
    print(f"[{PATH_ID}][{protocol:<5}] {tag}: msg={msg_id} att={attempt_id}", flush=True)

    return {
        "acknowledged": True,
        "message_id": msg_id,
        "attempt_id": attempt_id,
        "path_id": PATH_ID,
        "duplicate": is_duplicate,
        "status": status,
        "ack_id": str(uuid.uuid4()),
        "acknowledged_at": utc_now(),
    }


# ============================================================================
# 1. HTTP SERVER (Port 18080)
# ============================================================================
class HttpHandler(BaseHTTPRequestHandler):
    def send_json(self, code: int, data: Dict[str, Any]) -> None:
        body = json.dumps(data).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self) -> None:
        if self.path == "/health":
            self.send_json(200, {
                "status": "RUNNING",
                "path_id": PATH_ID,
                "protocols": ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
                "deduplication_supported": DEDUP_ENABLED,
                "total_received": len(received_ids),
                "duplicates_suppressed": duplicates_suppressed,
                "timestamp": utc_now(),
            })
        else:
            self.send_json(404, {"error": "Not found"})

    def do_POST(self) -> None:
        if self.path != "/deliver":
            self.send_json(404, {"error": "Not found"})
            return
        try:
            length = int(self.headers.get("Content-Length", "0"))
            raw = self.rfile.read(length)
            message = json.loads(raw.decode("utf-8"))
            if not isinstance(message, dict):
                self.send_json(400, {"error": "Payload must be a JSON object"})
                return
            ack = record_and_ack("HTTP", message)
            self.send_json(200, ack)
        except Exception as exc:
            self.send_json(400, {"acknowledged": False, "error": str(exc)})

    def log_message(self, format, *args):
        pass


def run_http_server() -> None:
    ThreadingHTTPServer.allow_reuse_address = True
    server = ThreadingHTTPServer(("0.0.0.0", HTTP_PORT), HttpHandler)
    print(f"  [1/5 HTTP  ] Listening on 0.0.0.0:{HTTP_PORT} (/deliver, /health)", flush=True)
    server.serve_forever()


# ============================================================================
# 2. CoAP SERVER (UDP Port 5683)
# ============================================================================
def run_coap_server() -> None:
    """RFC 7252 UDP CoAP Server echoing message_id, attempt_id, and dedup ACK."""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    if hasattr(socket, "SIO_UDP_CONNRESET"):
        try:
            sock.ioctl(socket.SIO_UDP_CONNRESET, False)
        except Exception:
            pass
    sock.bind(("0.0.0.0", COAP_PORT))
    print(f"  [2/5 CoAP  ] Listening on 0.0.0.0:{COAP_PORT} (UDP RFC 7252)", flush=True)

    while True:
        try:
            data, addr = sock.recvfrom(65535)
            if len(data) < 4:
                continue

            b0, _code, mid = data[0], data[1], (data[2] << 8) | data[3]
            token_len = b0 & 0x0F
            token = data[4:4 + token_len]

            payload_bytes = b""
            if b"\xff" in data:
                payload_bytes = data.split(b"\xff", 1)[1]

            if payload_bytes:
                try:
                    msg_obj = json.loads(payload_bytes.decode("utf-8"))
                    if isinstance(msg_obj, dict):
                        ack_dict = record_and_ack("COAP", msg_obj, fallback_mid=f"coap_mid_{mid}")
                    else:
                        ack_dict = {"acknowledged": True, "status": "RECEIVED", "ack_id": str(uuid.uuid4()), "acknowledged_at": utc_now()}
                except Exception:
                    ack_dict = {"acknowledged": True, "status": "RECEIVED", "ack_id": str(uuid.uuid4()), "acknowledged_at": utc_now()}
            else:
                # Empty CoAP ping (e.g. from check_coap_udp_alive)
                ack_dict = {"acknowledged": True, "status": "PING", "acknowledged_at": utc_now()}

            ack_header = bytearray([0x60 | token_len, 68, (mid >> 8) & 0xFF, mid & 0xFF])
            ack_body = json.dumps(ack_dict).encode("utf-8")
            response = bytes(ack_header) + token + (b"\xff" + ack_body if payload_bytes else b"")
            sock.sendto(response, addr)
        except Exception:
            time.sleep(0.01)


# ============================================================================
# 3. OPC UA SERVER (TCP Port 4840)
# ============================================================================
def run_opcua_server() -> None:
    """Run AsyncUA Server on port 4840 if installed, else TCP handshake responder."""
    try:
        from asyncua import Server, ua
        from asyncua.common.methods import uamethod

        async def _asyncua_main():
            server = Server()
            await server.init()
            server.set_endpoint(f"opc.tcp://0.0.0.0:{OPCUA_PORT}/freeopcua/server/")
            server.set_server_name(f"Objective2-Target-{PATH_ID}")
            ns_idx = await server.register_namespace("http://objective2.telemetry.org")

            @uamethod
            def deliver(parent, payload_str):
                try:
                    msg = json.loads(payload_str)
                    ack = record_and_ack("OPCUA", msg)
                    return json.dumps(ack)
                except Exception as ex:
                    return json.dumps({"acknowledged": False, "error": str(ex)})

            target_obj = await server.nodes.objects.add_object(ns_idx, "TargetReceiver")
            inarg = ua.Argument()
            inarg.Name = "Payload"
            inarg.DataType = ua.NodeId(ua.ObjectIds.String)
            inarg.ValueRank = -1
            inarg.ArrayDimensions = []
            outarg = ua.Argument()
            outarg.Name = "Ack"
            outarg.DataType = ua.NodeId(ua.ObjectIds.String)
            outarg.ValueRank = -1
            outarg.ArrayDimensions = []
            await target_obj.add_method(ns_idx, "Deliver", deliver, [inarg], [outarg])

            print(f"  [3/5 OPCUA ] Listening on 0.0.0.0:{OPCUA_PORT} (AsyncUA Server)", flush=True)
            async with server:
                while True:
                    await asyncio.sleep(1)

        asyncio.run(_asyncua_main())
    except ImportError:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("0.0.0.0", OPCUA_PORT))
        sock.listen(10)
        print(f"  [3/5 OPCUA ] Listening on 0.0.0.0:{OPCUA_PORT} (TCP Handshake Responder)", flush=True)
        while True:
            try:
                conn, _addr = sock.accept()
                with conn:
                    data = conn.recv(4096)
                    if data.startswith(b"HEL"):
                        ack_msg = (
                            b"ACKF"
                            + (28).to_bytes(4, "little")
                            + (0).to_bytes(4, "little")
                            + (65535).to_bytes(4, "little")
                            + (65535).to_bytes(4, "little")
                            + (0).to_bytes(4, "little")
                        )
                        conn.sendall(ack_msg)
            except Exception:
                time.sleep(0.01)


# ============================================================================
# 4. MQTT SUBSCRIBER (Path-Isolated + Legacy Topics)
# ============================================================================
def run_mqtt_subscriber() -> None:
    try:
        import paho.mqtt.client as mqtt

        path_slug = PATH_ID.lower()
        deliver_topic = f"objective2/{path_slug}/deliver"
        ack_topic = f"objective2/{path_slug}/ack"

        client_kwargs = {"client_id": f"obj2-receiver-{path_slug}-{uuid.uuid4().hex[:6]}"}
        if hasattr(mqtt, "CallbackAPIVersion"):
            client_kwargs["callback_api_version"] = mqtt.CallbackAPIVersion.VERSION2
        client = mqtt.Client(**client_kwargs)

        def on_connect(c, u, flags, rc, props=None):
            if rc == 0:
                c.subscribe(deliver_topic, qos=1)
                c.subscribe("objective2/deliver", qos=1)
                print(f"  [4/5 MQTT  ] Subscribed: {deliver_topic} -> {ack_topic} ({BROKER_HOST}:{MQTT_PORT})", flush=True)

        def on_msg(c, u, msg):
            try:
                payload = json.loads(msg.payload.decode("utf-8"))
                if not isinstance(payload, dict):
                    return
                ack = record_and_ack("MQTT", payload)
                reply_topic = ack_topic if path_slug in msg.topic else "objective2/ack"
                c.publish(reply_topic, json.dumps(ack), qos=1)
            except Exception:
                pass

        client.on_connect = on_connect
        client.on_message = on_msg
        client.connect(BROKER_HOST, MQTT_PORT, keepalive=60)
        client.loop_forever()
    except Exception as exc:
        print(f"  [4/5 MQTT  ] Standby ({exc})", flush=True)


# ============================================================================
# 5. AMQP CONSUMER (Path-Isolated Queue)
# ============================================================================
def run_amqp_consumer() -> None:
    try:
        import pika
    except ImportError as exc:
        print(f"  [5/5 AMQP  ] Standby (missing pika: {exc})", flush=True)
        return

    path_slug = PATH_ID.lower()
    delivery_queue = f"objective2.deliver.{path_slug}"
    ack_queue = f"objective2.ack.{path_slug}"
    creds = pika.PlainCredentials(AMQP_USER, AMQP_PASS)

    while True:
        conn = None
        try:
            params = pika.ConnectionParameters(
                host=BROKER_HOST,
                port=AMQP_PORT,
                credentials=creds,
                heartbeat=30,
                blocked_connection_timeout=30,
            )
            conn = pika.BlockingConnection(params)
            ch = conn.channel()
            ch.queue_declare(queue=delivery_queue, durable=False)
            ch.queue_declare(queue=ack_queue, durable=False)

            def on_msg(ch_in, method, props, body):
                try:
                    payload = json.loads(body.decode("utf-8"))
                    ack = record_and_ack("AMQP", payload)
                    ch_in.basic_publish(exchange="", routing_key=ack_queue, body=json.dumps(ack))
                    ch_in.basic_ack(delivery_tag=method.delivery_tag)
                except Exception:
                    try:
                        ch_in.basic_nack(delivery_tag=method.delivery_tag, requeue=False)
                    except Exception:
                        pass

            ch.basic_consume(queue=delivery_queue, on_message_callback=on_msg, auto_ack=False)
            print(f"  [5/5 AMQP  ] Consuming queue '{delivery_queue}' ({BROKER_HOST}:{AMQP_PORT})", flush=True)
            ch.start_consuming()
        except Exception as exc:
            print(f"  [5/5 AMQP  ] Reconnecting in 3s ({exc})", flush=True)
            time.sleep(3)
        finally:
            if conn is not None:
                try:
                    if conn.is_open:
                        conn.close()
                except Exception:
                    pass


def main() -> None:
    global DEDUP_ENABLED, PATH_ID, BROKER_HOST, AMQP_USER, AMQP_PASS

    parser = argparse.ArgumentParser(description="Objective 2 Unified Multi-Protocol Receiver")
    parser.add_argument("--path-id", default=None, choices=["PATH1", "PATH2"], help="Override auto-detected path")
    parser.add_argument("--broker-host", default=BROKER_HOST, help="MQTT/AMQP broker IP (default: 192.168.0.21)")
    parser.add_argument("--amqp-user", default=AMQP_USER)
    parser.add_argument("--amqp-pass", default=AMQP_PASS)
    parser.add_argument("--no-dedup", action="store_true", help="Disable deduplication for safety ablation testing")
    args = parser.parse_args()

    BROKER_HOST = args.broker_host
    AMQP_USER = args.amqp_user
    AMQP_PASS = args.amqp_pass
    PATH_ID = args.path_id or detect_path_id()
    DEDUP_ENABLED = not args.no_dedup

    load_existing_messages()

    print("=" * 72)
    print(f"  OBJECTIVE 2 UNIFIED 5-PROTOCOL TARGET RECEIVER ({PATH_ID})")
    print("=" * 72)
    print(f"Deduplication : {'ENABLED' if DEDUP_ENABLED else 'DISABLED (--no-dedup)'}")
    print(f"Receipt Log   : {RECEIVED_LOG}")
    print("-" * 72)

    for target_fn in (
        run_http_server,
        run_coap_server,
        run_opcua_server,
        run_mqtt_subscriber,
        run_amqp_consumer,
    ):
        threading.Thread(target=target_fn, daemon=True).start()

    print("-" * 72)
    print("All protocols active! Waiting for incoming transmissions...")
    print("=" * 72)

    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nUnified receiver stopped.")


if __name__ == "__main__":
    main()
