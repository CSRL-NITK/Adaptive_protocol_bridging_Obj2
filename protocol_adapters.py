"""
Concrete Protocol Adapters for Objective 2: Execution Layer
Implements BaseProtocolAdapter for HTTP, MQTT, AMQP, CoAP, and OPC UA.
Supports per-path broker topics/queues, delayed-ACK capture for WAIT_FOR_RECEIPT,
attempt_id correlation, and duplicate detection in standardized DeliveryResult.
"""

import asyncio
import concurrent.futures
import json
import logging
import os
import socket
import threading
import time
import uuid
from collections import deque
from typing import Any, Dict, Optional

logging.getLogger("aiocoap.blockwise").setLevel(logging.ERROR)
logging.getLogger("aiocoap").setLevel(logging.ERROR)

import aiocoap
import paho.mqtt.client as mqtt
import pika
from asyncua import Client as AsyncuaClient

from protocol_adapter_base import BaseProtocolAdapter
from delivery_result import (
    AckType,
    DeliveryResult,
    DeliveryStatus,
    classify_exception_status,
    make_failure_result,
)

import http_delivery_worker as http_worker
import mqtt_delivery_worker as mqtt_worker
import amqp_delivery_worker as amqp_worker
import coap_delivery_worker as coap_worker
import opcua_delivery_worker as opcua_worker


def check_tcp_port_open(host: str, port: int, timeout: float = 0.5) -> bool:
    """Return True if a TCP endpoint accepts a connection within timeout."""
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
            s.settimeout(timeout)
            return s.connect_ex((host, port)) == 0
    except Exception:
        return False


def check_coap_udp_alive(host: str, port: int, timeout: float = 0.3) -> bool:
    """Send an RFC 7252 CoAP Confirmable Empty Ping and return True if the server responds."""
    coap_con_empty_ping = b"\x40\x00\x00\x01"
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
            s.settimeout(timeout)
            s.connect((host, port))
            s.send(coap_con_empty_ping)
            data = s.recv(64)
            return len(data) >= 4
    except Exception:
        return False


def _run_coro_sync(coro):
    """Execute a coroutine from synchronous code, even if an event loop is already running."""
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        return asyncio.run(coro)
    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as pool:
        return pool.submit(asyncio.run, coro).result()


def _make_adapter_success(
    protocol: str,
    gateway: str,
    message_id: str,
    ack: Dict[str, Any],
    elapsed_ms: float,
    attempt_count: int,
    attempt_id: Optional[str] = None,
    extra_details: Optional[Dict[str, Any]] = None,
) -> DeliveryResult:
    """Build a standardized application-ACK DeliveryResult for protocol adapters."""
    is_dup = bool(ack.get("duplicate") or ack.get("status") == "ALREADY_RECEIVED")
    details: Dict[str, Any] = {
        "receiver_ack_id": ack.get("ack_id"),
        "receiver_ack_timestamp": ack.get("acknowledged_at"),
        "receiver_status": ack.get("status"),
        "duplicate_detected": is_dup,
        "attempt_id": attempt_id or ack.get("attempt_id"),
    }
    if extra_details:
        details.update(extra_details)
    return DeliveryResult(
        message_id=message_id,
        protocol=protocol,
        gateway=gateway,
        status=DeliveryStatus.SUCCESS_APPLICATION_ACK,
        latency_ms=round(elapsed_ms, 3),
        ack_type=AckType.APPLICATION,
        retry_count=max(0, attempt_count - 1),
        details=details,
    )


def _make_adapter_failure(
    protocol: str,
    gateway: str,
    message_id: str,
    exc: Exception,
    attempt_count: int,
    attempt_id: Optional[str] = None,
    ack_type: AckType = AckType.NONE,
) -> DeliveryResult:
    """Build a standardized failure DeliveryResult preserving broker-ACK evidence."""
    return DeliveryResult(
        message_id=message_id,
        protocol=protocol,
        gateway=gateway,
        status=classify_exception_status(exc),
        latency_ms=None,
        ack_type=ack_type,
        error_code=str(exc),
        retry_count=max(0, attempt_count - 1),
        details={"attempt_id": attempt_id} if attempt_id else {},
    )


# =====================================================================
# 1. HTTP Adapter
# =====================================================================
class HttpAdapter(BaseProtocolAdapter):
    def __init__(self, host: str = "127.0.0.1", port: int = 18080):
        super().__init__("HTTP", host, port)
        self.endpoint = f"http://{host}:{port}/deliver"

    def is_available(self) -> bool:
        return check_tcp_port_open(self.host, self.port)

    def deliver(
        self,
        message: Dict[str, Any],
        qos_profile: Dict[str, Any],
        attempt_count: int = 1,
        timeout_override_s: Optional[float] = None,
    ) -> DeliveryResult:
        message_id = message["message_id"]
        attempt_id = message.get("attempt_id")
        gateway = f"{self.host}:{self.port}"
        timeout_s = timeout_override_s or 5.0
        try:
            ack, elapsed_ms, _ = http_worker.send_http(message, url=self.endpoint, timeout=timeout_s)
            return _make_adapter_success(
                protocol="HTTP",
                gateway=gateway,
                message_id=message_id,
                ack=ack,
                elapsed_ms=elapsed_ms,
                attempt_count=attempt_count,
                attempt_id=attempt_id,
            )
        except Exception as exc:
            return _make_adapter_failure("HTTP", gateway, message_id, exc, attempt_count, attempt_id=attempt_id)


# =====================================================================
# 2. MQTT Adapter (Per-Instance Topics & Late-ACK Capture)
# =====================================================================
class MqttAdapter(BaseProtocolAdapter):
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 1886,
        delivery_topic: str = mqtt_worker.DELIVERY_TOPIC,
        ack_topic: str = mqtt_worker.ACK_TOPIC,
    ):
        super().__init__("MQTT", host, port)
        self.delivery_topic = delivery_topic
        self.ack_topic = ack_topic
        self._client: Optional[mqtt.Client] = None
        self._lock = threading.Lock()
        self._ack_lock = threading.Lock()
        self._pending_acks: Dict[str, Dict[str, Any]] = {}
        self._late_acks: Dict[str, Dict[str, Any]] = {}
        self._late_ack_order: deque = deque(maxlen=500)
        self._connected_event = threading.Event()
        self._subscribed_event = threading.Event()

    def _on_connect(self, client, userdata, flags, reason_code, properties=None):
        if reason_code == 0:
            client.subscribe(self.ack_topic, qos=1)
            self._connected_event.set()

    def _on_subscribe(self, client, userdata, mid, reason_code_list, properties=None):
        self._subscribed_event.set()

    def _on_message(self, client, userdata, msg):
        try:
            ack = json.loads(msg.payload.decode("utf-8"))
            msg_id = ack.get("message_id")
            if not ack.get("acknowledged") or not msg_id:
                return
            with self._ack_lock:
                waiter = self._pending_acks.get(msg_id)
                if waiter is None and len(self._pending_acks) == 1:
                    waiter = next(iter(self._pending_acks.values()))
                if waiter is not None:
                    waiter["ack"] = ack
                    waiter["received_at"] = mqtt_worker.utc_now()
                    waiter["received_perf"] = time.perf_counter()
                    waiter["event"].set()
                else:
                    self._late_acks[msg_id] = ack
                    self._late_ack_order.append(msg_id)
                    if len(self._late_acks) > 500:
                        oldest = self._late_ack_order.popleft()
                        if oldest != msg_id:
                            self._late_acks.pop(oldest, None)
        except Exception:
            pass

    def _ensure_connected(self):
        with self._lock:
            if self._client is not None:
                return self._client

            self._connected_event.clear()
            self._subscribed_event.clear()
            client = mqtt.Client(
                callback_api_version=mqtt.CallbackAPIVersion.VERSION2,
                client_id=f"obj2-adapter-mqtt-{uuid.uuid4().hex[:6]}",
                protocol=mqtt.MQTTv311,
            )
            client.on_connect = self._on_connect
            client.on_subscribe = self._on_subscribe
            client.on_message = self._on_message
            client.connect(self.host, self.port, keepalive=60)
            client.loop_start()

            if not self._connected_event.wait(timeout=5):
                client.loop_stop()
                client.disconnect()
                raise TimeoutError("MQTT connection failed to establish")
            self._subscribed_event.wait(timeout=2.0)

            self._client = client
            return self._client

    def close(self) -> None:
        """Disconnect the cached MQTT client and stop its network loop."""
        with self._lock:
            if self._client is not None:
                try:
                    self._client.disconnect()
                    self._client.loop_stop()
                finally:
                    self._client = None

    def is_available(self) -> bool:
        return check_tcp_port_open(self.host, self.port)

    def check_late_ack(self, message_id: str) -> Optional[Dict[str, Any]]:
        with self._ack_lock:
            return self._late_acks.pop(message_id, None)

    def deliver(
        self,
        message: Dict[str, Any],
        qos_profile: Dict[str, Any],
        attempt_count: int = 1,
        timeout_override_s: Optional[float] = None,
    ) -> DeliveryResult:
        message_id = message["message_id"]
        attempt_id = message.get("attempt_id")
        gateway = f"{self.host}:{self.port}"
        timeout_s = timeout_override_s or 5.0
        try:
            client = self._ensure_connected()
            ack, elapsed_ms, _ = mqtt_worker.send_mqtt(
                client,
                message,
                delivery_topic=self.delivery_topic,
                timeout_seconds=timeout_s,
                pending_map=self._pending_acks,
                map_lock=self._ack_lock,
            )
            return _make_adapter_success(
                protocol="MQTT",
                gateway=gateway,
                message_id=message_id,
                ack=ack,
                elapsed_ms=elapsed_ms,
                attempt_count=attempt_count,
                attempt_id=attempt_id,
                extra_details={"broker_puback_received": True, "topic": self.delivery_topic},
            )
        except Exception as exc:
            ack_type = AckType.BROKER if "Application ACK timeout" in str(exc) else AckType.NONE
            return _make_adapter_failure(
                "MQTT", gateway, message_id, exc, attempt_count, attempt_id=attempt_id, ack_type=ack_type
            )


# =====================================================================
# 3. AMQP Adapter (Per-Instance Queues & Late-ACK Capture)
# =====================================================================
class AmqpAdapter(BaseProtocolAdapter):
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 5672,
        delivery_queue: str = amqp_worker.DELIVERY_QUEUE,
        ack_queue: str = amqp_worker.ACK_QUEUE,
        username: Optional[str] = None,
        password: Optional[str] = None,
    ):
        super().__init__("AMQP", host, port)
        self.delivery_queue = delivery_queue
        self.ack_queue = ack_queue
        default_user = amqp_worker.AMQP_USER if host in ("127.0.0.1", "localhost") else "admin"
        default_pass = amqp_worker.AMQP_PASS if host in ("127.0.0.1", "localhost") else "admin"
        self.username = username or os.environ.get("AMQP_USER") or default_user
        self.password = password or os.environ.get("AMQP_PASS") or default_pass
        self._publish_conn = None
        self._publish_channel = None
        self._ack_conn = None
        self._ack_channel = None
        self._lock = threading.Lock()
        self._ack_lock = threading.Lock()
        self._pending_acks: Dict[str, Dict[str, Any]] = {}
        self._late_acks: Dict[str, Dict[str, Any]] = {}
        self._late_ack_order: deque = deque(maxlen=500)

    def _on_ack_message(self, ch, method, properties, body):
        try:
            ack = json.loads(body.decode("utf-8"))
            msg_id = ack.get("message_id")
            if ack.get("acknowledged") and msg_id:
                with self._ack_lock:
                    waiter = self._pending_acks.get(msg_id)
                    if waiter is None and len(self._pending_acks) == 1:
                        waiter = next(iter(self._pending_acks.values()))
                    if waiter is not None:
                        waiter["ack"] = ack
                        waiter["received_at"] = amqp_worker.utc_now()
                        waiter["received_perf"] = time.perf_counter()
                        waiter["event"].set()
                    else:
                        self._late_acks[msg_id] = ack
                        self._late_ack_order.append(msg_id)
                        if len(self._late_acks) > 500:
                            oldest = self._late_ack_order.popleft()
                            if oldest != msg_id:
                                self._late_acks.pop(oldest, None)
            ch.basic_ack(delivery_tag=method.delivery_tag)
        except Exception:
            try:
                ch.basic_ack(delivery_tag=method.delivery_tag)
            except Exception:
                pass

    def _ensure_connected(self):
        with self._lock:
            if self._publish_channel is not None and self._publish_channel.is_open:
                return self._publish_channel

            credentials = pika.PlainCredentials(self.username, self.password)
            parameters = pika.ConnectionParameters(
                host=self.host,
                port=self.port,
                virtual_host="/",
                credentials=credentials,
                heartbeat=60,
            )

            pub_conn = pika.BlockingConnection(parameters)
            pub_ch = pub_conn.channel()
            pub_ch.queue_declare(queue=self.delivery_queue, durable=False)
            pub_ch.queue_declare(queue=self.ack_queue, durable=False)
            pub_ch.confirm_delivery()

            ack_conn = pika.BlockingConnection(parameters)
            ack_ch = ack_conn.channel()
            ack_ch.queue_declare(queue=self.ack_queue, durable=False)
            ack_ch.basic_consume(
                queue=self.ack_queue,
                on_message_callback=self._on_ack_message,
                auto_ack=False,
            )

            ack_ready = threading.Event()
            t = threading.Thread(target=ack_ch.start_consuming, daemon=True)
            t.start()
            ack_conn.add_callback_threadsafe(ack_ready.set)
            ack_ready.wait(timeout=5)

            self._publish_conn = pub_conn
            self._publish_channel = pub_ch
            self._ack_conn = ack_conn
            self._ack_channel = ack_ch
            return self._publish_channel

    def close(self) -> None:
        """Stop the background AMQP ACK consumer and close open connections."""
        with self._lock:
            if self._ack_conn is not None and self._ack_channel is not None:
                try:
                    self._ack_conn.add_callback_threadsafe(self._ack_channel.stop_consuming)
                    self._ack_conn.close()
                except Exception:
                    pass
                self._ack_conn = None
                self._ack_channel = None
            if self._publish_conn is not None:
                try:
                    self._publish_conn.close()
                except Exception:
                    pass
                self._publish_conn = None
                self._publish_channel = None

    def is_available(self) -> bool:
        return check_tcp_port_open(self.host, self.port)

    def check_late_ack(self, message_id: str) -> Optional[Dict[str, Any]]:
        with self._ack_lock:
            return self._late_acks.pop(message_id, None)

    def deliver(
        self,
        message: Dict[str, Any],
        qos_profile: Dict[str, Any],
        attempt_count: int = 1,
        timeout_override_s: Optional[float] = None,
    ) -> DeliveryResult:
        message_id = message["message_id"]
        attempt_id = message.get("attempt_id")
        gateway = f"{self.host}:{self.port}"
        timeout_s = timeout_override_s or 5
        try:
            channel = self._ensure_connected()
            ack, elapsed_ms, _ = amqp_worker.send_amqp(
                channel,
                message,
                timeout_seconds=timeout_s,
                delivery_queue=self.delivery_queue,
                pending_map=self._pending_acks,
                map_lock=self._ack_lock,
            )
            return _make_adapter_success(
                protocol="AMQP",
                gateway=gateway,
                message_id=message_id,
                ack=ack,
                elapsed_ms=elapsed_ms,
                attempt_count=attempt_count,
                attempt_id=attempt_id,
                extra_details={"publisher_confirms_enabled": True, "queue": self.delivery_queue},
            )
        except Exception as exc:
            ack_type = AckType.BROKER if "Application ACK timeout" in str(exc) else AckType.NONE
            return _make_adapter_failure(
                "AMQP", gateway, message_id, exc, attempt_count, attempt_id=attempt_id, ack_type=ack_type
            )


# =====================================================================
# 4. CoAP Adapter
# =====================================================================
class CoapAdapter(BaseProtocolAdapter):
    def __init__(self, host: str = "127.0.0.1", port: int = 15683):
        super().__init__("COAP", host, port)
        self.uri = f"coap://{host}:{port}/deliver"

    def is_available(self) -> bool:
        return check_coap_udp_alive(self.host, self.port)

    def deliver(
        self,
        message: Dict[str, Any],
        qos_profile: Dict[str, Any],
        attempt_count: int = 1,
        timeout_override_s: Optional[float] = None,
    ) -> DeliveryResult:
        message_id = message["message_id"]
        attempt_id = message.get("attempt_id")
        gateway = f"{self.host}:{self.port}"
        timeout_s = timeout_override_s or 5.0

        async def _do_send():
            client_ctx = await aiocoap.Context.create_client_context()
            try:
                return await coap_worker.send_coap_request(client_ctx, self.uri, message, timeout_s=timeout_s)
            finally:
                await client_ctx.shutdown()

        try:
            ack, elapsed_ms, _ = _run_coro_sync(_do_send())
            return _make_adapter_success(
                protocol="COAP",
                gateway=gateway,
                message_id=message_id,
                ack=ack,
                elapsed_ms=elapsed_ms,
                attempt_count=attempt_count,
                attempt_id=attempt_id,
            )
        except Exception as exc:
            return _make_adapter_failure("COAP", gateway, message_id, exc, attempt_count, attempt_id=attempt_id)


# =====================================================================
# 5. OPC UA Adapter
# =====================================================================
class OpcuaAdapter(BaseProtocolAdapter):
    def __init__(self, host: str = "127.0.0.1", port: int = 14840):
        super().__init__("OPCUA", host, port)
        self.endpoint = f"opc.tcp://{host}:{port}/freeopcua/server/"
        self.namespace_uri = "http://objective2.telemetry.org"

    def is_available(self) -> bool:
        return check_tcp_port_open(self.host, self.port)

    def deliver(
        self,
        message: Dict[str, Any],
        qos_profile: Dict[str, Any],
        attempt_count: int = 1,
        timeout_override_s: Optional[float] = None,
    ) -> DeliveryResult:
        message_id = message["message_id"]
        attempt_id = message.get("attempt_id")
        gateway = f"{self.host}:{self.port}"
        timeout_s = timeout_override_s or 5.0

        async def _do_send():
            async with AsyncuaClient(url=self.endpoint) as client:
                idx = await client.get_namespace_index(self.namespace_uri)
                return await opcua_worker.send_opcua_request(client, idx, message, timeout_s=timeout_s)

        try:
            ack, elapsed_ms, _ = _run_coro_sync(_do_send())
            return _make_adapter_success(
                protocol="OPCUA",
                gateway=gateway,
                message_id=message_id,
                ack=ack,
                elapsed_ms=elapsed_ms,
                attempt_count=attempt_count,
                attempt_id=attempt_id,
            )
        except Exception as exc:
            return _make_adapter_failure("OPCUA", gateway, message_id, exc, attempt_count, attempt_id=attempt_id)
