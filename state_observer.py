import argparse
import json
import math
import os
import platform
import re
import socket
import subprocess
import time

from datetime import datetime, timezone
from pathlib import Path


# ============================================================
# CONFIGURATION
# ============================================================

BASE_DIR = Path(__file__).resolve().parent
LOG_DIR = BASE_DIR / "logs"

BROKER_HOST = "192.168.0.21"
BROKER_PORT = 9092

CONNECT_TIMEOUT_SECONDS = 2.0
DEFAULT_CPU_INTERVAL_SECONDS = 0.2


# ============================================================
# GENERAL HELPERS
# ============================================================

def utc_now():
    """Return the current UTC time as an ISO-8601 string."""
    return datetime.now(timezone.utc).isoformat()


def parse_timestamp(value):
    """Parse ISO timestamps; treat timezone-naive Objective 1 timestamps as IST."""
    if not isinstance(value, str) or not value.strip():
        return None

    try:
        parsed = datetime.fromisoformat(
            value.strip().replace("Z", "+00:00")
        )

        if parsed.tzinfo is None:
            # Objective 1 currently emits timezone-naive IST timestamps.
            from datetime import timedelta
            ist = timezone(timedelta(hours=5, minutes=30))
            parsed = parsed.replace(tzinfo=ist)

        return parsed.astimezone(timezone.utc)

    except (ValueError, TypeError, OverflowError):
        return None


def safe_float(value):
    """Convert a value to a finite float, or return None."""
    if isinstance(value, bool):
        return None

    try:
        result = float(value)
        return result if math.isfinite(result) else None
    except (TypeError, ValueError, OverflowError):
        return None


def read_json_file(path):
    """Read a JSON file. Return None when no path is supplied."""
    if path is None:
        return None

    file_path = Path(path)

    with file_path.open("r", encoding="utf-8") as file:
        return json.load(file)


def append_jsonl(path, record):
    """Append one JSON record to a JSON Lines file."""
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)

    with path.open("a", encoding="utf-8") as file:
        file.write(json.dumps(record, default=str) + "\n")


# ============================================================
# TCP ENDPOINT CONNECTIVITY
# ============================================================

def check_tcp_endpoint(
    host,
    port,
    timeout=CONNECT_TIMEOUT_SECONDS,
):
    """
    Measure whether a TCP endpoint accepts a connection.

    tcp_connect_latency_ms measures TCP connection establishment.
    It is not end-to-end application-message delivery latency.
    """
    result = {
        "measurement_status": "MEASURED",
        "host": host,
        "port": port,
        "reachable": False,
        "tcp_connect_latency_ms": None,
        "error": None,
    }

    start = time.perf_counter()

    try:
        with socket.create_connection(
            (host, int(port)),
            timeout=timeout,
        ):
            result["reachable"] = True

        result["tcp_connect_latency_ms"] = round(
            (time.perf_counter() - start) * 1000.0,
            3,
        )

    except (OSError, ValueError, TypeError) as exc:
        result["error"] = str(exc)

    return result


# ============================================================
# HOST CPU AND MEMORY MEASUREMENTS
# ============================================================

def read_cpu_counters():
    """Read Linux CPU counters from /proc/stat."""
    with open("/proc/stat", "r", encoding="utf-8") as file:
        first_line = file.readline().strip()

    parts = first_line.split()

    if not parts or parts[0] != "cpu":
        raise RuntimeError("Could not read aggregate CPU counters")

    values = [int(value) for value in parts[1:]]

    if len(values) < 4:
        raise RuntimeError("Insufficient CPU counters")

    idle = values[3]

    # Linux /proc/stat includes iowait as an idle counter.
    if len(values) > 4:
        idle += values[4]

    total = sum(values)

    return total, idle


def measure_cpu_usage(interval_seconds=DEFAULT_CPU_INTERVAL_SECONDS):
    """Estimate CPU utilisation over the requested sampling interval."""
    result = {
        "measurement_status": "NOT_MEASURED",
        "cpu_usage_percent": None,
        "sampling_interval_seconds": interval_seconds,
        "error": None,
    }

    try:
        interval = safe_float(interval_seconds)

        if interval is None or interval <= 0:
            raise ValueError("CPU interval must be greater than zero")

        total_1, idle_1 = read_cpu_counters()
        time.sleep(interval)
        total_2, idle_2 = read_cpu_counters()

        total_delta = total_2 - total_1
        idle_delta = idle_2 - idle_1

        if total_delta <= 0:
            raise RuntimeError("CPU counters did not advance")

        usage = 100.0 * (
            1.0 - idle_delta / total_delta
        )

        result["measurement_status"] = "MEASURED"
        result["cpu_usage_percent"] = round(
            min(100.0, max(0.0, usage)),
            2,
        )

    except (OSError, ValueError, RuntimeError) as exc:
        try:
            import psutil
            usage = psutil.cpu_percent(interval=interval_seconds)
            result["measurement_status"] = "MEASURED"
            result["cpu_usage_percent"] = round(min(100.0, max(0.0, float(usage))), 2)
            result["error"] = None
        except Exception:
            result["error"] = str(exc)

    return result


def measure_memory():
    """Measure memory usage of the host running this observer."""
    result = {
        "measurement_status": "NOT_MEASURED",
        "memory_total_kb": None,
        "memory_available_kb": None,
        "memory_usage_percent": None,
        "error": None,
    }

    try:
        values = {}

        with open("/proc/meminfo", "r", encoding="utf-8") as file:
            for line in file:
                if ":" not in line:
                    continue

                key, value = line.split(":", 1)
                fields = value.strip().split()

                if fields:
                    values[key] = int(fields[0])

        total = values.get("MemTotal")
        available = values.get("MemAvailable")

        if total is None or total <= 0 or available is None:
            raise RuntimeError("Required memory counters unavailable")

        used = max(0, total - available)

        result.update({
            "measurement_status": "MEASURED",
            "memory_total_kb": total,
            "memory_available_kb": available,
            "memory_usage_percent": round(
                100.0 * used / total,
                2,
            ),
        })

    except (OSError, ValueError, RuntimeError) as exc:
        try:
            import psutil
            mem = psutil.virtual_memory()
            result.update({
                "measurement_status": "MEASURED",
                "memory_total_kb": int(mem.total // 1024),
                "memory_available_kb": int(mem.available // 1024),
                "memory_usage_percent": round(float(mem.percent), 2),
                "error": None,
            })
        except Exception:
            result["error"] = str(exc)

    return result


# ============================================================
# NETWORK PATH LATENCY AND PACKET LOSS
# ============================================================

def measure_network_path(
    host,
    count=4,
    timeout_seconds=1,
):
    """
    Use the system ping command to measure ICMP round-trip latency
    and packet loss to a host.

    ICMP may be blocked or rate-limited. These results do not
    measure application-message delivery latency.
    """
    result = {
        "measurement_status": "NOT_MEASURED",
        "host": host,
        "packets_sent": count,
        "packets_received": None,
        "packet_loss_percent": None,
        "path_latency_ms": None,
        "error": None,
    }

    try:
        if count < 1:
            raise ValueError("Ping count must be at least one")

        is_windows = platform.system().lower().startswith("win")
        ping_cmd = (
            ["ping", "-n", str(count), "-w", str(int(timeout_seconds * 1000)), host]
            if is_windows
            else ["ping", "-n", "-c", str(count), "-W", str(timeout_seconds), host]
        )
        completed = subprocess.run(
            ping_cmd,
            capture_output=True,
            text=True,
            timeout=count * timeout_seconds + 3,
            check=False,
        )

        output = completed.stdout + "\n" + completed.stderr

        packet_match = re.search(
            r"(\d+)\s+packets transmitted,\s*(\d+)"
            r"\s+(?:packets )?received",
            output,
            flags=re.IGNORECASE,
        ) or re.search(
            r"Sent\s*=\s*(\d+),\s*Received\s*=\s*(\d+)",
            output,
            flags=re.IGNORECASE,
        )

        if packet_match:
            sent = int(packet_match.group(1))
            received = int(packet_match.group(2))

            result["packets_sent"] = sent
            result["packets_received"] = received

            if sent > 0:
                result["packet_loss_percent"] = round(
                    100.0 * (sent - received) / sent,
                    2,
                )

            result["measurement_status"] = "MEASURED"

        # Common Linux ping output: rtt min/avg/max/mdev = 0.1/0.2/0.3/0.05 ms
        # Common Windows ping output: Minimum = 0ms, Maximum = 1ms, Average = 0ms
        latency_match = re.search(
            r"(?:rtt|round-trip).*?=\s*"
            r"([\d.]+)/([\d.]+)/([\d.]+)",
            output,
            flags=re.IGNORECASE,
        )
        win_latency_match = re.search(
            r"Average\s*=\s*([\d.]+)\s*ms",
            output,
            flags=re.IGNORECASE,
        )

        if latency_match:
            result["path_latency_ms"] = float(latency_match.group(2))
        elif win_latency_match:
            result["path_latency_ms"] = float(win_latency_match.group(1))

        if not packet_match:
            result["error"] = (
                output.strip()[-500:]
                or f"ping exited with code {completed.returncode}"
            )

    except FileNotFoundError:
        result["error"] = "ping command is not installed"

    except subprocess.TimeoutExpired:
        result["error"] = "ping command timed out"

    except (OSError, ValueError, TypeError) as exc:
        result["error"] = str(exc)

    return result


# ============================================================
# LOCAL NETWORK INTERFACE COUNTERS
# ============================================================

def measure_network_interfaces():
    """Read cumulative Linux interface counters; these are not latency metrics."""
    result = {
        "measurement_status": "NOT_MEASURED",
        "source": "/proc/net/dev",
        "counter_semantics": "cumulative_since_interface_or_host_start",
        "interfaces": [],
        "error": None,
    }
    try:
        with open("/proc/net/dev", "r", encoding="utf-8") as file:
            lines = file.readlines()[2:]
        for line in lines:
            if ":" not in line:
                continue
            name, values_text = line.split(":", 1)
            name = name.strip()
            values = [int(item) for item in values_text.split()]
            if len(values) < 16:
                continue
            if name == "lo":
                continue
            operstate_path = Path("/sys/class/net") / name / "operstate"
            try:
                operstate = operstate_path.read_text(encoding="utf-8").strip()
            except OSError:
                operstate = "UNKNOWN"
            result["interfaces"].append({
                "name": name,
                "operstate": operstate,
                "rx_bytes_total": values[0],
                "rx_packets_total": values[1],
                "rx_errors_total": values[2],
                "rx_dropped_total": values[3],
                "tx_bytes_total": values[8],
                "tx_packets_total": values[9],
                "tx_errors_total": values[10],
                "tx_dropped_total": values[11],
            })
        result["measurement_status"] = (
            "MEASURED" if result["interfaces"] else "NOT_MEASURED"
        )
        if not result["interfaces"]:
            result["error"] = "no_non_loopback_interfaces_found"
    except (OSError, ValueError) as exc:
        result["error"] = str(exc)
    return result


# ============================================================
# MESSAGE STATE
# ============================================================

def observe_message_state(message, now=None, delivery_history=None):
    """
    Observe canonical message age, QoS deadline, expiry, priority,
    payload size, acknowledgement requirement, and retry budget.
    """
    if not isinstance(message, dict):
        return {
            "status": "NOT_MEASURED",
            "reason": "message_not_supplied",
        }

    canonical = message.get("canonical_message") or {}
    qos = message.get("qos") or {}
    measurements = message.get("measurements") or {}
    runtime = message.get("delivery_runtime") or {}

    if not isinstance(canonical, dict):
        canonical = {}

    if not isinstance(qos, dict):
        qos = {}

    if not isinstance(measurements, dict):
        measurements = {}

    if not isinstance(runtime, dict):
        runtime = {}

    timestamp_value = canonical.get("timestamp")
    timestamp = parse_timestamp(timestamp_value)

    if now is None:
        current_time = datetime.now(timezone.utc)
    elif isinstance(now, datetime):
        current_time = now
        if current_time.tzinfo is None:
            current_time = current_time.replace(tzinfo=timezone.utc)
        current_time = current_time.astimezone(timezone.utc)
    else:
        current_time = parse_timestamp(now)

    age_ms = None
    deadline_remaining_ms = None
    expiry_remaining_ms = None
    deadline_missed = None
    expired = None
    timestamp_note = "timestamp_valid"

    if timestamp is None:
        timestamp_note = "timestamp_invalid"
    elif current_time is None:
        timestamp_note = "current_time_invalid"
    else:
        age_ms = (
            current_time - timestamp
        ).total_seconds() * 1000.0
        if age_ms < 0:
            timestamp_note = "future_timestamp_or_clock_skew"

        deadline_ms = safe_float(qos.get("deadline_ms"))
        expiry_ms = safe_float(qos.get("expiry_ms"))

        if deadline_ms is not None and deadline_ms >= 0:
            deadline_remaining_ms = deadline_ms - age_ms
            deadline_missed = deadline_remaining_ms < 0

        if expiry_ms is not None and expiry_ms >= 0:
            expiry_remaining_ms = expiry_ms - age_ms
            expired = expiry_remaining_ms < 0

    payload_size = safe_float(
        measurements.get("payload_size_bytes")
    )

    retry_budget = qos.get("retry_budget")
    if isinstance(retry_budget, bool) or not isinstance(
        retry_budget, int
    ):
        retry_budget = None

    attempt_count = runtime.get("attempt_count", 0)
    if isinstance(attempt_count, bool) or not isinstance(
        attempt_count, int
    ):
        attempt_count = None

    message_status = (
        "MEASURED"
        if age_ms is not None
        else "PARTIALLY_MEASURED"
    )

    return {
        "status": message_status,
        "message_id": message.get("message_id"),
        "observation_id": canonical.get("observation_id"),
        "domain": canonical.get("domain"),
        "source_protocol": canonical.get("protocol"),
        "message_category": qos.get("message_category"),
        "priority": qos.get("priority"),
        "payload_size_bytes": payload_size,
        "message_timestamp": timestamp_value,
        "message_age_ms": (
            round(age_ms, 3) if age_ms is not None else None
        ),
        "deadline_ms": qos.get("deadline_ms"),
        "deadline_remaining_ms": (
            round(deadline_remaining_ms, 3)
            if deadline_remaining_ms is not None
            else None
        ),
        "deadline_already_missed": deadline_missed,
        "expiry_ms": qos.get("expiry_ms"),
        "expiry_remaining_ms": (
            round(expiry_remaining_ms, 3)
            if expiry_remaining_ms is not None
            else None
        ),
        "expired": expired,
        "retry_budget": retry_budget,
        "attempt_count": attempt_count,
        "acknowledgement_required": qos.get(
            "acknowledgement_required"
        ),
        # A message-side runtime hint such as PENDING is not proof of a
        # delivery event. Only explicit delivery-monitor evidence may set
        # an acknowledgement status here.
        "acknowledgement_status": (
            observe_delivery_state(delivery_history)["acknowledgement_status"]
            if isinstance(delivery_history, dict)
            else "UNKNOWN"
        ),
        "timestamp_note": timestamp_note,
        "clock_skew_detected": bool(age_ms is not None and age_ms < 0),
    }


# ============================================================
# DELIVERY STATE
# ============================================================

def observe_delivery_state(delivery_history=None):
    """Read explicit delivery-monitor events; never infer delivery from connectivity."""
    empty = {
        "status": "NOT_MEASURED",
        "attempt_count": None,
        "acknowledged": None,
        "acknowledgement_status": "UNKNOWN",
        "latency_ms": None,
        "send_timestamp": None,
        "acknowledgement_timestamp": None,
        "error": None,
    }
    if not isinstance(delivery_history, dict):
        return empty

    attempt_count = delivery_history.get("attempt_count")
    if isinstance(attempt_count, bool) or not isinstance(attempt_count, int) or attempt_count < 0:
        attempt_count = None

    acknowledged = delivery_history.get("acknowledged")
    if not isinstance(acknowledged, bool):
        acknowledged = None

    send_timestamp = delivery_history.get("send_timestamp")
    ack_timestamp = delivery_history.get("acknowledgement_timestamp")
    latency_ms = safe_float(delivery_history.get("latency_ms"))

    # If both explicit event timestamps exist, calculate their elapsed time.
    if latency_ms is None and send_timestamp and ack_timestamp:
        sent = parse_timestamp(send_timestamp)
        acked = parse_timestamp(ack_timestamp)
        if sent is not None and acked is not None:
            derived = (acked - sent).total_seconds() * 1000.0
            if derived >= 0:
                latency_ms = round(derived, 3)

    if acknowledged is True:
        ack_status = "ACKNOWLEDGED"
    elif acknowledged is False:
        ack_status = "NOT_ACKNOWLEDGED"
    else:
        ack_status = delivery_history.get("acknowledgement_status", "UNKNOWN")
        if not isinstance(ack_status, str):
            ack_status = "UNKNOWN"

    has_evidence = any((
        attempt_count is not None,
        acknowledged is not None,
        latency_ms is not None,
        bool(send_timestamp),
        bool(ack_timestamp),
        bool(delivery_history.get("error")),
    ))

    return {
        "status": "MEASURED" if has_evidence else "PARTIALLY_MEASURED",
        "attempt_count": attempt_count,
        "acknowledged": acknowledged,
        "acknowledgement_status": ack_status,
        "latency_ms": latency_ms,
        "send_timestamp": send_timestamp,
        "acknowledgement_timestamp": ack_timestamp,
        "error": delivery_history.get("error"),
        "receipt_status": delivery_history.get("receipt_status", ack_status.lower()),
        "last_protocol": delivery_history.get("last_protocol"),
        "last_path_id": delivery_history.get("last_path_id"),
        "last_option_idx": delivery_history.get("last_option_idx"),
        "time_since_last_attempt_ms": safe_float(delivery_history.get("time_since_last_attempt_ms")),
        "estimated_processed_prob": safe_float(delivery_history.get("estimated_processed_prob")),
        "deduplication_supported": delivery_history.get("deduplication_supported"),
        "duplicate_risk": delivery_history.get("duplicate_risk"),
        "measurement_source": delivery_history.get("measurement_source", "supplied_delivery_event"),
    }


# ============================================================
# FAILURE STATE
# ============================================================

def observe_failure_state(message_state, delivery_history=None):
    """Calculate retries remaining; retry_budget counts retries after the first attempt."""
    if not isinstance(message_state, dict):
        message_state = {}
    if not isinstance(delivery_history, dict):
        return {
            "status": "NOT_MEASURED",
            "attempt_count": None,
            "consecutive_failures": None,
            "last_error": None,
            "retry_budget_remaining": None,
            "retry_budget_semantics": "retries_after_initial_attempt",
            "message_expired": message_state.get("expired"),
        }

    attempt_count = delivery_history.get("attempt_count")
    failures = delivery_history.get("consecutive_failures")
    retry_budget = message_state.get("retry_budget")

    valid_attempts = isinstance(attempt_count, int) and not isinstance(attempt_count, bool) and attempt_count >= 0
    valid_failures = isinstance(failures, int) and not isinstance(failures, bool) and failures >= 0
    valid_budget = isinstance(retry_budget, int) and not isinstance(retry_budget, bool) and retry_budget >= 0

    retry_remaining = None
    if valid_attempts and valid_budget:
        retries_used = max(0, attempt_count - 1)
        retry_remaining = max(0, retry_budget - retries_used)

    failure_rate = None
    if valid_attempts and valid_failures and attempt_count > 0:
        failure_rate = round(min(1.0, failures / attempt_count), 4)
    elif valid_attempts and valid_failures:
        failure_rate = 0.0

    complete = valid_attempts and valid_failures and valid_budget
    return {
        "status": "MEASURED" if complete else "PARTIALLY_MEASURED",
        "attempt_count": attempt_count if valid_attempts else None,
        "consecutive_failures": failures if valid_failures else None,
        "failure_rate": failure_rate,
        "last_error": delivery_history.get("error"),
        "retry_budget": retry_budget if valid_budget else None,
        "retry_budget_remaining": retry_remaining,
        "retry_budget_semantics": "retries_after_initial_attempt",
        "message_expired": message_state.get("expired"),
    }


# ============================================================
# COMBINED STATE OBSERVER
# ============================================================

def observe_state(
    message=None,
    delivery_history=None,
    endpoints=None,
    cpu_interval_seconds=DEFAULT_CPU_INTERVAL_SECONDS,
    enable_icmp_probe=False,
    gateway_host_ip=BROKER_HOST,
    protocol_availability=None,
    path_endpoints=None,
    sdn_telemetry=None,
    active_sdn_path=None,
):
    """Collect message, gateway-host, network-interface, SDN, delivery and failure state.

    Phase 2a/2b additions:
      - ``path_endpoints`` triggers TCP probes of physical paths for features 22 & 23.
      - ``sdn_telemetry`` accepts live Omada SDN snapshots keyed by path_id so stale
        or unverified controller state is surfaced explicitly without hardcoding.
    """
    if endpoints is None:
        endpoints = [{"host": BROKER_HOST, "port": BROKER_PORT}]

    endpoint_probes = []
    network_probes = []
    for endpoint in endpoints:
        if not isinstance(endpoint, dict):
            continue
        host = endpoint.get("host")
        port = endpoint.get("port")
        if host and port is not None:
            endpoint_probes.append(check_tcp_endpoint(host, port))
        if enable_icmp_probe and host:
            network_probes.append(measure_network_path(host))

    # ---- Phase 2a: concurrent dual-path TCP probes ----------------------------
    path1_probe: dict = {}
    path2_probe: dict = {}
    if isinstance(path_endpoints, dict):
        cfg1 = path_endpoints.get("PATH1") or {}
        cfg2 = path_endpoints.get("PATH2") or {}
        # Run probes sequentially (non-blocking within 2 s each)
        if cfg1.get("host") and cfg1.get("port"):
            path1_probe = check_tcp_endpoint(cfg1["host"], int(cfg1["port"]))
        if cfg2.get("host") and cfg2.get("port"):
            path2_probe = check_tcp_endpoint(cfg2["host"], int(cfg2["port"]))

    path1_rtt_ms = path1_probe.get("tcp_connect_latency_ms")
    path2_rtt_ms = path2_probe.get("tcp_connect_latency_ms")
    path1_available = bool(path1_probe.get("reachable", False))
    path2_available = bool(path2_probe.get("reachable", False))
    # ---------------------------------------------------------------------------

    cpu_state = measure_cpu_usage(interval_seconds=cpu_interval_seconds)
    memory_state = measure_memory()
    interface_state = measure_network_interfaces()
    message_state = observe_message_state(message, delivery_history=delivery_history)
    delivery_state = observe_delivery_state(delivery_history)
    failure_state = observe_failure_state(message_state, delivery_history)

    avail_map = {
        str(k).lower(): bool(v)
        for k, v in (protocol_availability or {}).items()
    }
    tcp_reachable = any(item.get("reachable") is True for item in endpoint_probes)
    tcp_measured = bool(endpoint_probes)
    gateway_state = {
        "status": "MEASURED" if cpu_state["measurement_status"] == "MEASURED" and memory_state["measurement_status"] == "MEASURED" else "PARTIALLY_MEASURED",
        "host_ip": gateway_host_ip,
        "hostname": socket.gethostname(),
        "measurement_scope": "gateway_and_consumer_host_resources",
        "observer_process": {"pid": os.getpid(), "status": "RUNNING"},
        "cpu": cpu_state,
        "memory": memory_state,
        "cpu_percent": cpu_state.get("cpu_usage_percent"),
        "memory_percent": memory_state.get("memory_usage_percent"),
        "http_available": avail_map.get("http", False),
        "mqtt_available": avail_map.get("mqtt", False),
        "amqp_available": avail_map.get("amqp", False),
        "coap_available": avail_map.get("coap", False),
        "opcua_available": avail_map.get("opcua", False),
        "kafka_endpoint": {
            "status": "MEASURED" if tcp_measured else "NOT_MEASURED",
            "reachable": tcp_reachable if tcp_measured else None,
            "probes": endpoint_probes,
            "measurement_note": "TCP connection establishment only; not message delivery",
        },
    }

    # ---- SDN telemetry fusion (Omada Controller snapshots) ------------------
    sdn_paths_norm = {}
    sdn_connected = False
    sdn_fresh = False
    if isinstance(sdn_telemetry, dict):
        for pid, snap in sdn_telemetry.items():
            if hasattr(snap, "to_dict"):
                snap_d = snap.to_dict()
            elif isinstance(snap, dict):
                snap_d = dict(snap)
            else:
                continue
            sdn_paths_norm[pid] = snap_d
            if snap_d.get("controller_reachable"):
                sdn_connected = True
            if snap_d.get("controller_reachable") and not snap_d.get("is_stale", True):
                sdn_fresh = True

    def _sdn_path_field(pid, key, default=None):
        return (sdn_paths_norm.get(pid) or {}).get(key, default)

    p1_sdn_verified = bool(_sdn_path_field("PATH1", "verified", False))
    p2_sdn_verified = bool(_sdn_path_field("PATH2", "verified", False))
    p1_sdn_link_up = _sdn_path_field("PATH1", "link_up")
    p2_sdn_link_up = _sdn_path_field("PATH2", "link_up")

    # Path is physically available only if endpoint responds AND (if SDN verified link_up is False, mark down)
    if p1_sdn_link_up is False:
        path1_available = False
    if p2_sdn_link_up is False:
        path2_available = False

    probe_rtt_candidates = [v for v in (path1_rtt_ms, path2_rtt_ms) if v is not None]
    best_probe_rtt = min(probe_rtt_candidates) if probe_rtt_candidates else None

    # ICMP path fields are populated only when explicitly requested.
    primary_network = network_probes[0] if network_probes else None
    path_latency_ms = primary_network.get("path_latency_ms") if primary_network else None
    packet_loss_pct = primary_network.get("packet_loss_percent") if primary_network else None
    network_state = {
        "status": "MEASURED" if interface_state["measurement_status"] == "MEASURED" else "PARTIALLY_MEASURED",
        "measurement_scope": "local_gateway_host_network_interfaces",
        "interfaces": interface_state,
        "icmp_probe_enabled": bool(enable_icmp_probe),
        "icmp_probes": network_probes,
        "path_latency_ms": path_latency_ms,
        "probe_rtt_ms": best_probe_rtt,
        "packet_loss_percent": packet_loss_pct,
        "measured_rtt_ms": path_latency_ms,
        "estimated_loss_rate": (
            round(packet_loss_pct / 100.0, 4) if packet_loss_pct is not None else None
        ),
        "is_connected": tcp_reachable if tcp_measured else True,
        # Phase 2a/2b dual-path & SDN fields
        "path1_rtt_ms": path1_rtt_ms,
        "path2_rtt_ms": path2_rtt_ms,
        "path1_available": path1_available,
        "path2_available": path2_available,
        "path1_probe": path1_probe,
        "path2_probe": path2_probe,
        "path1_sdn_verified": p1_sdn_verified,
        "path2_sdn_verified": p2_sdn_verified,
        "path1_sdn_load": _sdn_path_field("PATH1", "utilization_ratio"),
        "path2_sdn_load": _sdn_path_field("PATH2", "utilization_ratio"),
        "path1_sdn_loss": _sdn_path_field("PATH1", "packet_drop_rate"),
        "path2_sdn_loss": _sdn_path_field("PATH2", "packet_drop_rate"),
        "path1_congestion_cost": _sdn_path_field("PATH1", "congestion_cost", 0.0),
        "path2_congestion_cost": _sdn_path_field("PATH2", "congestion_cost", 0.0),
        "measurement_note": (
            "ICMP round-trip to configured endpoint; not application delivery latency"
            if primary_network else
            "Dual-path TCP probes + interface counters + SDN telemetry"
        ),
    }

    sdn_state = {
        "controller_connected": sdn_connected,
        "telemetry_fresh": sdn_fresh,
        "active_path_id": active_sdn_path,
        "paths": sdn_paths_norm,
    }

    return {
        "timestamp": utc_now(),
        "message_state": message_state,
        "gateway_state": gateway_state,
        "network_state": network_state,
        "sdn_state": sdn_state,
        "delivery_state": delivery_state,
        "failure_state": failure_state,
    }


def get_default_sample_message(domain="oaq_l_03", field="CH4", value=48.5, unit="ppm"):
    """Generates a realistic canonical telemetry message from Objective 1 for standalone observation."""
    now_iso = utc_now()
    is_critical = "ch4" in field.lower() or "gas" in field.lower()
    return {
        "message_id": f"obs_{domain}_{field}_{int(time.time()*1000)}",
        "canonical_message": {
            "observation_id": f"urn:city:telemetry:{domain}:{field}",
            "domain": domain,
            "protocol": "Kafka",
            "field": field,
            "value": float(value),
            "unit": unit,
            "timestamp": now_iso
        },
        "qos": {
            "priority": 1 if is_critical else 2,
            "deadline_ms": 250 if is_critical else 1000,
            "expiry_ms": 500 if is_critical else 2000,
            "min_reliability": 0.999 if is_critical else 0.98,
            "message_category": "critical_environmental_alert" if is_critical else "telemetry_update",
            "retry_budget": 3 if is_critical else 2,
            "acknowledgement_required": True
        },
        "measurements": {
            "payload_size_bytes": 256.0
        },
        "delivery_runtime": {
            "attempt_count": 1
        }
    }


def get_default_sample_delivery_history():
    """Default delivery tracking state for in-flight telemetry message."""
    now_iso = utc_now()
    return {
        "attempt_count": 1,
        "consecutive_failures": 0,
        "acknowledged": None,
        "acknowledgement_status": "PENDING",
        "latency_ms": None,
        "send_timestamp": now_iso,
        "acknowledgement_timestamp": None,
        "error": None,
        "measurement_source": "pipeline_runtime_monitor"
    }


# ============================================================
# COMMAND-LINE ENTRY POINT
# ============================================================

def main():
    parser = argparse.ArgumentParser(
        description="Objective 2 State Observer"
    )

    parser.add_argument(
        "--message-file",
        help="JSON file containing one enriched QoS message",
    )

    parser.add_argument(
        "--delivery-file",
        help="JSON file containing delivery-monitor measurements",
    )

    parser.add_argument(
        "--no-sample",
        action="store_true",
        help="Do not supply default sample telemetry if files are omitted",
    )

    parser.add_argument(
        "--domain",
        default="oaq_l_03",
        help="Sensor domain for default sample (default: oaq_l_03)",
    )

    parser.add_argument(
        "--field",
        default="CH4",
        help="Sensor field for default sample (default: CH4)",
    )

    parser.add_argument(
        "--value",
        type=float,
        default=48.5,
        help="Sensor value for default sample (default: 48.5)",
    )

    parser.add_argument(
        "--unit",
        default="ppm",
        help="Sensor unit for default sample (default: ppm)",
    )

    parser.add_argument(
        "--cpu-interval",
        type=float,
        default=DEFAULT_CPU_INTERVAL_SECONDS,
        help="CPU sampling interval in seconds (default: 0.2)",
    )

    parser.add_argument(
        "--icmp-probe",
        action="store_true",
        help="Enable optional ICMP probes (can block; not enabled during Kafka consumption)",
    )

    parser.add_argument(
        "--output",
        default=str(LOG_DIR / "state_observations.jsonl"),
        help="JSONL output path",
    )

    args = parser.parse_args()

    if args.cpu_interval <= 0:
        parser.error("--cpu-interval must be greater than zero")

    try:
        if args.message_file:
            message = read_json_file(args.message_file)
        elif not args.no_sample:
            message = get_default_sample_message(
                domain=args.domain, field=args.field, value=args.value, unit=args.unit
            )
        else:
            message = None

        if args.delivery_file:
            delivery_history = read_json_file(args.delivery_file)
        elif not args.no_sample:
            delivery_history = get_default_sample_delivery_history()
        else:
            delivery_history = None

        state = observe_state(
            message=message,
            delivery_history=delivery_history,
            cpu_interval_seconds=args.cpu_interval,
            enable_icmp_probe=args.icmp_probe,
        )

        append_jsonl(args.output, state)

        print(json.dumps(state, indent=2, default=str))
        print(f"\nState observation appended to: {args.output}")

    except (OSError, json.JSONDecodeError) as exc:
        parser.error(f"Could not read/write input or output file: {exc}")


if __name__ == "__main__":
    main()
