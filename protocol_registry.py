"""
Protocol and Gateway Registry for Objective 2: Adaptive Bridging & SDN Recovery.
Maintains registered protocol adapters per SDN path, dynamic endpoint capabilities,
and both the 10 delivery-option tuples and the 15-action recovery action map.

Delivery options (0-9 = 5 protocols × 2 SDN physical paths):
  0: HTTP_PATH1   5: HTTP_PATH2
  1: MQTT_PATH1   6: MQTT_PATH2
  2: AMQP_PATH1   7: AMQP_PATH2
  3: COAP_PATH1   8: COAP_PATH2
  4: OPCUA_PATH1  9: OPCUA_PATH2

Expanded recovery actions (10-14):
  10: WAIT_FOR_RECEIPT
  11: RETRY_SAME_OPTION
  12: REROUTE_TO_PATH1
  13: REROUTE_TO_PATH2
  14: STOP_OR_EXPIRE
"""

import json
import threading
import time
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

from protocol_adapter_base import BaseProtocolAdapter
from omada_sdn_controller import load_sdn_config


def _load_default_path_hosts() -> Dict[str, Dict[str, Any]]:
    cfg = load_sdn_config()
    paths = cfg.get("paths", {})
    out: Dict[str, Dict[str, Any]] = {}
    for path_id, pcfg in paths.items():
        host = pcfg.get("destination_host") or pcfg.get("host")
        port = int(pcfg.get("http_port", 18080))
        if host:
            out[path_id] = {"host": host, "port": port, **pcfg}
    if not out:
        out = {
            "PATH1": {"host": "10.42.0.96", "port": 18080},
            "PATH2": {"host": "10.43.0.91", "port": 18080},
        }
    return out


# Physical path endpoints loaded dynamically from sdn_config.json / env
PATH_HOSTS: Dict[str, Dict[str, Any]] = _load_default_path_hosts()
MQTT_PORTS: Dict[str, int] = {
    pid: int(pcfg.get("mqtt_port", 1883)) for pid, pcfg in PATH_HOSTS.items()
}

# Canonical 10 delivery option indices -> (protocol, path_id)
ACTION_MAP: Dict[int, Tuple[str, str]] = {
    0: ("HTTP",  "PATH1"),
    1: ("MQTT",  "PATH1"),
    2: ("AMQP",  "PATH1"),
    3: ("COAP",  "PATH1"),
    4: ("OPCUA", "PATH1"),
    5: ("HTTP",  "PATH2"),
    6: ("MQTT",  "PATH2"),
    7: ("AMQP",  "PATH2"),
    8: ("COAP",  "PATH2"),
    9: ("OPCUA", "PATH2"),
}

ACTION_NAMES: List[str] = [f"{p}_P{int(i >= 5) + 1}" for i, (p, _) in ACTION_MAP.items()]

# Expanded 15-action recovery action space matching DDQN recovery formulation
RECOVERY_WAIT_ACTION = 10
RECOVERY_RETRY_ACTION = 11
RECOVERY_REROUTE_PATH1_ACTION = 12
RECOVERY_REROUTE_PATH2_ACTION = 13
RECOVERY_STOP_ACTION = 14

RECOVERY_ACTION_MAP: Dict[int, Dict[str, Any]] = {
    **{
        idx: {
            "kind": "OPTION",
            "protocol": proto,
            "path_id": path,
            "label": f"{proto}_{path}",
        }
        for idx, (proto, path) in ACTION_MAP.items()
    },
    RECOVERY_WAIT_ACTION: {
        "kind": "WAIT_FOR_RECEIPT",
        "protocol": None,
        "path_id": None,
        "label": "WAIT_FOR_RECEIPT",
    },
    RECOVERY_RETRY_ACTION: {
        "kind": "RETRY_SAME_OPTION",
        "protocol": None,
        "path_id": None,
        "label": "RETRY_SAME_OPTION",
    },
    RECOVERY_REROUTE_PATH1_ACTION: {
        "kind": "REROUTE_TO_PATH",
        "protocol": None,
        "path_id": "PATH1",
        "label": "REROUTE_TO_PATH1",
    },
    RECOVERY_REROUTE_PATH2_ACTION: {
        "kind": "REROUTE_TO_PATH",
        "protocol": None,
        "path_id": "PATH2",
        "label": "REROUTE_TO_PATH2",
    },
    RECOVERY_STOP_ACTION: {
        "kind": "STOP_OR_EXPIRE",
        "protocol": None,
        "path_id": None,
        "label": "STOP_OR_EXPIRE",
    },
}

RECOVERY_ACTION_NAMES: List[str] = [
    RECOVERY_ACTION_MAP[idx]["label"] for idx in sorted(RECOVERY_ACTION_MAP.keys())
]


def option_index_for(protocol: str, path_id: str) -> Optional[int]:
    """Return option index 0..9 for (protocol, path_id), or None."""
    p_up = str(protocol).upper()
    k_up = str(path_id).upper()
    for idx, (p, k) in ACTION_MAP.items():
        if p == p_up and k == k_up:
            return idx
    return None


class ProtocolRegistry:
    def __init__(self, capability_cache_ttl_s: float = 10.0):
        # Keyed by "{PROTOCOL}_{PATH_ID}" e.g. "HTTP_PATH1"
        self._adapters: Dict[str, BaseProtocolAdapter] = {}
        self._gateway_metadata: Dict[str, Dict[str, Any]] = {}
        self._target_capabilities: Dict[str, List[str]] = {
            "default":     ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
            "air_quality": ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
            "smart_water": ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
            "hydroponics": ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
            "wf_test1":    ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
            "oaq_l_03":    ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
        }
        self._endpoint_caps_cache: Dict[str, Tuple[float, Dict[str, Any]]] = {}
        self._caps_lock = threading.Lock()
        self.capability_cache_ttl_s = capability_cache_ttl_s

    def register_adapter(
        self,
        adapter: BaseProtocolAdapter,
        path_id: str = "PATH1",
        gateway_id: Optional[str] = None,
    ):
        """Register adapter keyed by '{PROTOCOL}_{path_id}' (preserving PATH1 default plain key)."""
        proto_key = adapter.name.upper()
        path_upper = path_id.upper()
        path_key = f"{proto_key}_{path_upper}"
        self._adapters[path_key] = adapter
        if path_upper == "PATH1" or proto_key not in self._adapters:
            self._adapters[proto_key] = adapter

        gw_key = gateway_id or f"gw_{proto_key.lower()}_{path_id.lower()}_{adapter.host}:{adapter.port}"
        self._gateway_metadata[gw_key] = {
            "protocol": proto_key,
            "path_id": path_upper,
            "host": adapter.host,
            "port": adapter.port,
            "adapter": adapter,
        }

    def get_adapter(self, protocol_name: str, path_id: Optional[str] = "PATH1") -> Optional[BaseProtocolAdapter]:
        """
        Lookup adapter strictly by (protocol, path_id).
        Falls back to plain protocol key only when path_id is None or no path-scoped adapters exist.
        """
        proto_key = protocol_name.upper()
        if path_id:
            path_key = f"{proto_key}_{path_id.upper()}"
            if path_key in self._adapters:
                return self._adapters[path_key]
            # If path-scoped adapters exist for other paths of this protocol, do NOT leak PATH1 onto PATH2
            has_any_scoped = any(k.startswith(f"{proto_key}_") for k in self._adapters)
            if has_any_scoped:
                return None
        return self._adapters.get(proto_key)

    def get_adapter_for_action(self, action: int) -> Optional[BaseProtocolAdapter]:
        """Direct lookup by integer option index (0-9)."""
        if action not in ACTION_MAP:
            return None
        proto, path = ACTION_MAP[action]
        return self.get_adapter(proto, path)

    def get_available_protocols(self) -> List[str]:
        """Return unique registered base protocol names (not composite keys)."""
        seen: List[str] = []
        for k, adapter in self._adapters.items():
            name = adapter.name.upper()
            if name not in seen:
                seen.append(name)
        return seen

    def get_gateway_info(self, gateway_id: str) -> Optional[Dict[str, Any]]:
        return self._gateway_metadata.get(gateway_id)

    def get_target_supported_protocols(self, domain: str) -> List[str]:
        return list(
            self._target_capabilities.get(domain.lower(), self._target_capabilities["default"])
        )

    def get_all_path_adapters(self) -> Dict[str, BaseProtocolAdapter]:
        """Return only path-specific keyed adapters (keys containing '_PATH')."""
        return {k: v for k, v in self._adapters.items() if "_PATH" in k}

    def discover_endpoint_capabilities(
        self,
        path_id: str = "PATH1",
        force: bool = False,
        timeout_s: float = 0.5,
    ) -> Dict[str, Any]:
        """
        Query HTTP target /health endpoint to discover live receiver capabilities
        (deduplication_supported, supported protocols) without hardcoding.
        """
        http_adapter = self.get_adapter("HTTP", path_id)
        if http_adapter is None:
            return {"discovered": False, "deduplication_supported": False}

        cache_key = f"{http_adapter.host}:{http_adapter.port}"
        now = time.monotonic()
        with self._caps_lock:
            if not force and cache_key in self._endpoint_caps_cache:
                ts, cached = self._endpoint_caps_cache[cache_key]
                if (now - ts) <= self.capability_cache_ttl_s:
                    return dict(cached)

        url = f"http://{http_adapter.host}:{http_adapter.port}/health"
        caps: Dict[str, Any] = {"discovered": False, "deduplication_supported": False}
        try:
            req = urllib.request.Request(url, method="GET")
            with urllib.request.urlopen(req, timeout=timeout_s) as resp:
                body = json.loads(resp.read().decode("utf-8"))
            if isinstance(body, dict):
                caps = {
                    "discovered": True,
                    "deduplication_supported": bool(body.get("deduplication_supported", False)),
                    "protocols": [str(p).upper() for p in body.get("protocols", []) if isinstance(p, str)],
                    "status": body.get("status"),
                }
        except Exception:
            pass

        with self._caps_lock:
            self._endpoint_caps_cache[cache_key] = (now, caps)
        return dict(caps)


def create_default_registry(sdn_config: Optional[Dict[str, Any]] = None) -> ProtocolRegistry:
    """
    Create multi-path registry dynamically from sdn_config.json (5 protocols × configured paths).
    """
    from protocol_adapters import HttpAdapter, MqttAdapter, AmqpAdapter, CoapAdapter, OpcuaAdapter

    cfg = sdn_config if sdn_config is not None else load_sdn_config()
    paths_cfg = cfg.get("paths", {}) or {}
    if not paths_cfg:
        paths_cfg = PATH_HOSTS

    registry = ProtocolRegistry()

    for path_id, pcfg in paths_cfg.items():
        h = pcfg.get("destination_host") or pcfg.get("host")
        if not h:
            continue
        http_port = int(pcfg.get("http_port", pcfg.get("port", 18080)))
        coap_port = int(pcfg.get("coap_port", 5683))
        opcua_port = int(pcfg.get("opcua_port", 4840))

        mqtt_host = pcfg.get("mqtt_host") or pcfg.get("gateway_ip") or h
        mqtt_port = int(pcfg.get("mqtt_port", 1883))
        mqtt_delivery_topic = pcfg.get("mqtt_delivery_topic", "objective2/deliver")
        mqtt_ack_topic = pcfg.get("mqtt_ack_topic", "objective2/ack")

        amqp_host = pcfg.get("amqp_host") or "192.168.0.21"
        amqp_port = int(pcfg.get("amqp_port", 5672))
        amqp_delivery_queue = pcfg.get("amqp_delivery_queue", "objective2.deliver")
        amqp_ack_queue = pcfg.get("amqp_ack_queue", "objective2.ack")
        amqp_user = pcfg.get("amqp_user")
        amqp_pass = pcfg.get("amqp_pass")

        registry.register_adapter(HttpAdapter(host=h, port=http_port), path_id=path_id)
        registry.register_adapter(
            MqttAdapter(
                host=mqtt_host,
                port=mqtt_port,
                delivery_topic=mqtt_delivery_topic,
                ack_topic=mqtt_ack_topic,
            ),
            path_id=path_id,
        )
        registry.register_adapter(
            AmqpAdapter(
                host=amqp_host,
                port=amqp_port,
                delivery_queue=amqp_delivery_queue,
                ack_queue=amqp_ack_queue,
                username=amqp_user,
                password=amqp_pass,
            ),
            path_id=path_id,
        )
        registry.register_adapter(CoapAdapter(host=h, port=coap_port), path_id=path_id)
        registry.register_adapter(OpcuaAdapter(host=h, port=opcua_port), path_id=path_id)

    return registry
