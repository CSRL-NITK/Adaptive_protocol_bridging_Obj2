import json
import math
from kafka import KafkaConsumer

def calculate_dynamic_qos(canonical_msg):
    app_reqs = canonical_msg.get("application_requirements") or {}
    
    # 1. Physical byte measurement of payload
    raw_bytes = len(json.dumps(canonical_msg).encode("utf-8"))
    payload_size_bytes = app_reqs.get("message_size_bytes") or raw_bytes
    
    # 2. Extract Objective 1 parameters
    deadline_ms = float(app_reqs.get("deadline_ms") or 2000.0)
    reliability = float(app_reqs.get("min_reliability") or 0.95)
    criticality = str(app_reqs.get("criticality", "normal")).lower()
    latency_sens = str(app_reqs.get("latency_sensitivity", "normal")).lower()
    
    # 3. Dynamic Retry Budget Calculation (No hardcoded rules!)
    t_attempt_ms = 120.0 if latency_sens == "ultra_low" else (1000.0 if latency_sens == "low" else 250.0)
    time_allowed_attempts = max(1, int(deadline_ms // t_attempt_ms))
    
    q = 0.15
    epsilon = max(1e-4, 1.0 - reliability)
    reliability_needed_attempts = max(1, math.ceil(math.log(epsilon) / math.log(q)))
    
    total_attempts = min(time_allowed_attempts, reliability_needed_attempts)
    retry_budget = max(0, min(4, total_attempts - 1))
    
    prio_map = {"critical": 1, "high": 2, "normal": 3, "low": 4}
    
    return {
        "priority": prio_map.get(criticality, 3),
        "deadline_ms": deadline_ms,
        "reliability": reliability,
        "criticality": criticality,
        "payload_size_bytes": payload_size_bytes,
        "retry_budget": retry_budget,
        "latency_sensitivity": latency_sens,
        "target_protocol_hint": app_reqs.get("target_protocol"),
        "ordering_required": app_reqs.get("ordering_required", False),
        "calculation_basis": "Dynamic Reliability Theory & Time-Budget"
    }

consumer = KafkaConsumer(
    "city.telemetry.semantic",
    bootstrap_servers="192.168.0.21:9092",
    auto_offset_reset="latest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

print(">>> Streaming live Kafka records with DYNAMICALLY CALCULATED QoS (Ctrl+C to stop):\n")

for record in consumer:
    raw = record.value
    qos_profile = calculate_dynamic_qos(raw)
    
    print("=" * 65)
    print(f"SENSOR: {raw.get('field_name')} = {raw.get('value')} {raw.get('unit')} | Domain: {raw.get('domain')}")
    print("-" * 65)
    print("DYNAMIC QoS PROFILE (CALCULATED):")
    print(json.dumps(qos_profile, indent=2))
    print("=" * 65 + "\n")
