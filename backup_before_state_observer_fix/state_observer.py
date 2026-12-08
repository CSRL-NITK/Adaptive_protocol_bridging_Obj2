import argparse
import json
import math
import os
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
        result["error"] = str(exc)

    return result


def measure_memory():
    """Measure memory usage of the Linux host running this observer."""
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

        completed = subprocess.run(
            [
                "ping",
                "-n",
                "-c", str(count),
                "-W", str(timeout_seconds),
                host,
            ],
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

        # Common Linux ping output:
        # rtt min/avg/max/mdev = 0.1/0.2/0.3/0.05 ms
        latency_match = re.search(
            r"(?:rtt|round-trip).*?=\s*"
            r"([\d.]+)/([\d.]+)/([\d.]+)",
            output,
            flags=re.IGNORECASE,
        )

        if latency_match:
            result["path_latency_ms"] = float(
                latency_match.group(2)
            )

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

def observe_message_state(message, now=None):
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
        "acknowledgement_status": runtime.get(
            "acknowledgement_status", "UNKNOWN"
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

    complete = valid_attempts and valid_failures and valid_budget
    return {
        "status": "MEASURED" if complete else "PARTIALLY_MEASURED",
        "attempt_count": attempt_count if valid_attempts else None,
        "consecutive_failures": failures if valid_failures else None,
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
):
    """Collect message, gateway-host, network-interface, delivery and failure state.

    The configured gateway and consumer are co-located on 192.168.0.21.
    ICMP probing is opt-in because probing the local host is not a meaningful
    external-path measurement and would add blocking delay to every message.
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

    cpu_state = measure_cpu_usage(interval_seconds=cpu_interval_seconds)
    memory_state = measure_memory()
    interface_state = measure_network_interfaces()
    message_state = observe_message_state(message)
    delivery_state = observe_delivery_state(delivery_history)
    failure_state = observe_failure_state(message_state, delivery_history)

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
        "kafka_endpoint": {
            "status": "MEASURED" if tcp_measured else "NOT_MEASURED",
            "reachable": tcp_reachable if tcp_measured else None,
            "probes": endpoint_probes,
            "measurement_note": "TCP connection establishment only; not message delivery",
        },
    }

    # ICMP path fields are populated only when explicitly requested.
    primary_network = network_probes[0] if network_probes else None
    network_state = {
        "status": "MEASURED" if interface_state["measurement_status"] == "MEASURED" else "PARTIALLY_MEASURED",
        "measurement_scope": "local_gateway_host_network_interfaces",
        "interfaces": interface_state,
        "icmp_probe_enabled": bool(enable_icmp_probe),
        "icmp_probes": network_probes,
        "path_latency_ms": primary_network.get("path_latency_ms") if primary_network else None,
        "packet_loss_percent": primary_network.get("packet_loss_percent") if primary_network else None,
        "measurement_note": (
            "ICMP round-trip to configured endpoint; not application delivery latency"
            if primary_network else
            "Cumulative local interface counters only; no end-to-end path latency measured"
        ),
    }

    return {
        "timestamp": utc_now(),
        "message_state": message_state,
        "gateway_state": gateway_state,
        "network_state": network_state,
        "delivery_state": delivery_state,
        "failure_state": failure_state,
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
        message = read_json_file(args.message_file)
        delivery_history = read_json_file(args.delivery_file)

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
