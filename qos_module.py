"""Standalone Objective 2 QoS policy module. Python 3.10+, standard library only."""
import copy
import json
import math
from datetime import datetime
from pathlib import Path

class QoSError(ValueError):
    """Invalid canonical message or QoS policy."""

REQUIRED_FIELDS = ("observation_id", "protocol", "domain", "timestamp", "value")

def calculate_retry_budget(min_reliability, nominal_p_loss=0.10):
    """
    Dynamically calculate required retry budget from reliability target:
    P_success = 1 - (p_loss)^(retries + 1) >= min_reliability
    (retries + 1) * ln(p_loss) <= ln(1 - min_reliability)
    retries = ceil(ln(1 - min_reliability) / ln(p_loss))
    """
    if min_reliability is None or min_reliability <= 0:
        return 0
    if min_reliability >= 1.0:
        return 3
    try:
        needed = math.ceil(math.log(1.0 - float(min_reliability)) / math.log(nominal_p_loss))
        return max(0, min(needed, 4))
    except (ValueError, ZeroDivisionError):
        return 2

def calculate_expiry_ms(deadline_ms, multiplier=2.0):
    """Dynamically calculate expiry buffer TTL from deadline."""
    if deadline_ms is None or deadline_ms < 0:
        return 10000.0
    return float(deadline_ms) * float(multiplier)

def derive_priority(criticality, latency_sensitivity):
    """Dynamically derive priority (1=highest, 4=lowest) from criticality and latency sensitivity."""
    crit = str(criticality or "").strip().lower()
    lat = str(latency_sensitivity or "").strip().lower()
    if crit in {"critical", "emergency", "alarm"}:
        return 1
    if crit == "high" or lat == "high":
        return 2
    if crit == "normal" or lat == "medium":
        return 3
    return 4

def derive_acknowledgement_required(min_reliability, criticality, ordering_required):
    """Dynamically determine whether end-to-end ACK is required."""
    crit = str(criticality or "").strip().lower()
    rel = float(min_reliability) if min_reliability is not None else 0.99
    ordering = bool(ordering_required) if ordering_required is not None else False
    return rel >= 0.95 or crit in {"critical", "high"} or ordering

def validate_canonical_message(message):
    if not isinstance(message, dict):
        raise QoSError("Canonical message must be a JSON object.")
    missing = [k for k in REQUIRED_FIELDS if k not in message]
    if missing:
        raise QoSError(f"Missing required canonical fields: {missing}")
    for key in ("observation_id", "protocol", "domain", "timestamp"):
        if not isinstance(message[key], str) or not message[key].strip():
            raise QoSError(f"{key} must be a non-empty string.")
    if isinstance(message["value"], bool) or not isinstance(message["value"], (int, float)):
        raise QoSError("value must be numeric for this observation schema.")
    try:
        datetime.fromisoformat(message["timestamp"].replace("Z", "+00:00"))
    except ValueError as exc:
        raise QoSError("timestamp must be ISO-8601.") from exc
    if "provenance" in message and not isinstance(message["provenance"], dict):
        raise QoSError("provenance must be an object when provided.")

def _validate_policy(category, p):
    required = {
        "priority",
        "deadline_ms",
        "min_reliability",
        "retry_budget",
        "acknowledgement_required",
        "expiry_ms",
        "application_type",
    }

    if not isinstance(p, dict) or required - set(p):
        missing = sorted(required - set(p or {}))
        raise QoSError(
            f"Policy {category} is invalid or missing {missing}."
        )

    if (
        not isinstance(p["priority"], int)
        or isinstance(p["priority"], bool)
        or p["priority"] < 1
    ):
        raise QoSError(f"{category}.priority must be an integer >= 1.")

    for key in ("deadline_ms", "retry_budget", "expiry_ms"):
        value = p[key]
        if (
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or value < 0
        ):
            raise QoSError(f"{category}.{key} must be non-negative.")

    reliability = p["min_reliability"]
    if (
        isinstance(reliability, bool)
        or not isinstance(reliability, (int, float))
        or not 0 <= reliability <= 1
    ):
        raise QoSError(
            f"{category}.min_reliability must be in [0, 1]."
        )

    if not isinstance(p["acknowledgement_required"], bool):
        raise QoSError(
            f"{category}.acknowledgement_required must be boolean."
        )

    if (
        not isinstance(p["application_type"], str)
        or not p["application_type"].strip()
    ):
        raise QoSError(
            f"{category}.application_type must be a non-empty string."
        )

def load_policies(path):
    try:
        data = json.loads(Path(path).read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise QoSError(f"Cannot load valid policy JSON from {path}") from exc
    if not isinstance(data, dict) or not isinstance(data.get("categories"), dict):
        raise QoSError("Policy file must contain a categories object.")
    if not isinstance(data.get("policy_version"), str):
        raise QoSError("policy_version must be a string.")
    for category, policy in data["categories"].items():
        _validate_policy(category, policy)
    return data

def classify_message(message, application_metadata=None):
    """Use explicit trusted category, event, or Objective 1 application_requirements; otherwise default."""
    meta = application_metadata or {}
    category = meta.get("message_category", message.get("message_category"))
    if category:
        if not isinstance(category, str):
            raise QoSError("message_category must be a string.")
        return category.upper(), "explicit_category"
    event = meta.get("event_type", message.get("event_type"))
    if isinstance(event, str) and event.upper() in {"ALARM", "CRITICAL_ALARM", "THRESHOLD_EXCEEDED"}:
        return "CRITICAL_ALARM", "explicit_event_type"
    app_req = meta.get("application_requirements", message.get("application_requirements"))
    if isinstance(app_req, dict):
        criticality = str(app_req.get("criticality", "")).strip().lower()
        latency_sens = str(app_req.get("latency_sensitivity", "")).strip().lower()
        app_class = str(app_req.get("application_class", "")).strip().lower()
        if criticality in {"critical", "high", "alarm", "emergency"} or "alarm" in app_class:
            return "CRITICAL_ALARM", "application_requirements"
        if latency_sens == "high" or "time_sensitive" in app_class or "monitoring" in criticality:
            return "TIME_SENSITIVE_MONITORING", "application_requirements"
    if "observation_id" in message and "value" in message:
        return "ROUTINE_TELEMETRY", "observation_default"
    raise QoSError("Message category is ambiguous; no classification rule matched.")

def measure_message(message):
    try:
        serialized = json.dumps(message, ensure_ascii=False, separators=(",", ":"), allow_nan=False, default=str).encode("utf-8")
    except Exception:
        clean = {k: v for k, v in message.items() if not str(k).startswith("_")}
        serialized = json.dumps(clean, ensure_ascii=False, separators=(",", ":"), allow_nan=False, default=str).encode("utf-8")
    return {"payload_size_bytes": len(serialized), "serialization": "compact_json_utf8"}

def enrich_message(message, policies, application_metadata=None):
    validate_canonical_message(message)
    category, reason = classify_message(message, application_metadata)
    if category not in policies["categories"]:
        raise QoSError(f"No policy exists for category {category}; add a reviewed policy.")
    policy = copy.deepcopy(policies["categories"][category])

    # Dynamic adaptation: adapt strictly from Objective 1 application_requirements without hardcoded values
    meta = application_metadata or {}
    app_req = meta.get("application_requirements") or message.get("application_requirements")
    if isinstance(app_req, dict):
        # 1. Adopt explicit SLA parameters directly from Objective 1
        if "deadline_ms" in app_req and app_req["deadline_ms"] is not None:
            policy["deadline_ms"] = float(app_req["deadline_ms"])
        if "min_reliability" in app_req and app_req["min_reliability"] is not None:
            policy["min_reliability"] = float(app_req["min_reliability"])

        # 2. Map application type/class dynamically
        if "application_class" in app_req and app_req["application_class"]:
            policy["application_type"] = str(app_req["application_class"]).upper()
        elif "application_type" in app_req and app_req["application_type"]:
            policy["application_type"] = str(app_req["application_type"]).upper()

        # 3. Dynamically derive priority from criticality and latency sensitivity
        if "priority" in app_req and app_req["priority"] is not None:
            policy["priority"] = int(app_req["priority"])
        else:
            policy["priority"] = derive_priority(
                app_req.get("criticality"),
                app_req.get("latency_sensitivity")
            )

        # 4. Dynamically derive acknowledgement requirement
        if "acknowledgement_required" in app_req and app_req["acknowledgement_required"] is not None:
            policy["acknowledgement_required"] = bool(app_req["acknowledgement_required"])
        else:
            policy["acknowledgement_required"] = derive_acknowledgement_required(
                policy["min_reliability"],
                app_req.get("criticality"),
                app_req.get("ordering_required")
            )

        # 5. Dynamically calculate retry budget from reliability formula: ceil(ln(1-R)/ln(p_loss))
        if "retry_budget" in app_req and app_req["retry_budget"] is not None:
            policy["retry_budget"] = int(app_req["retry_budget"])
        else:
            policy["retry_budget"] = calculate_retry_budget(policy["min_reliability"])

        # 6. Dynamically calculate expiry buffer TTL: alpha * deadline_ms (alpha = 2.0)
        if "expiry_ms" in app_req and app_req["expiry_ms"] is not None:
            policy["expiry_ms"] = float(app_req["expiry_ms"])
        else:
            policy["expiry_ms"] = calculate_expiry_ms(policy["deadline_ms"])

    return {
        "message_id": message["observation_id"],
        "canonical_message": copy.deepcopy(message),
        "qos": {**policy, "message_category": category, "policy_version": policies["policy_version"]},
        "classification": {"method": reason, "source_domain": message["domain"], "source_protocol": message["protocol"]},
        "measurements": measure_message(message),
        "delivery_runtime": {"attempt_count": 0, "acknowledgement_status": "PENDING"}
    }

if __name__ == "__main__":
    base = Path(__file__).resolve().parent
    policies = load_policies(base / "qos_policies.json")
    example = {
        "observation_id": "urn:enviromap:obs:iaq5:pms5003:pm25:1728123456789",
        "source_platform": "urn:enviromap:platform:eclipse_milo_opcua",
        "protocol": "OPC_UA", "domain": "air_quality", "station_id": "iaq_station_floor_5",
        "canonical_property_uri": "https://saref.etsi.org/saref4envi/ParticulateMatter",
        "property_label": "Fine Particulate Matter (PM2.5)", "value": 18.42,
        "unit_label": "ug/m3", "timestamp": "2026-10-05T11:10:41.764Z"
    }
    print(json.dumps(enrich_message(example, policies), indent=2))
