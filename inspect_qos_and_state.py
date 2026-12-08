"""
Inspect QoS Policy Engine and State Observer Output
Usage:
  python3 inspect_qos_and_state.py
  python3 inspect_qos_and_state.py --domain wf_test1 --field flow_rate --value 18.2
  python3 inspect_qos_and_state.py --domain oaq_l_03 --field CH4 --value 75.0
"""

import sys
import json
import argparse
from qos_module import QoSEngine
from state_observer import StateObserver
from state_encoder import StateEncoder


def run_inspection(domain="oaq_l_03", field="CH4", value=48.5, unit="ppm"):
    print("=" * 80)
    print("       OBJECTIVE 2: QoS POLICY ENGINE & STATE OBSERVER INSPECTION")
    print("=" * 80)

    # 1. Initialize Engines
    qos_engine = QoSEngine()
    observer = StateObserver(default_gateway_host="127.0.0.1")
    encoder = StateEncoder()

    # 2. Construct Sample Canonical Telemetry
    sample_msg = {
        "message_id": f"msg_inspect_{domain}_{field}",
        "domain": domain,
        "field_name": field,
        "field": field,
        "value": float(value),
        "unit": unit,
        "source_protocol": "Kafka",
        "data_size_bytes": 256
    }
    print(f"\n[+] Input Canonical Message:")
    print(f"    Domain: {domain} | Field: {field} | Value: {value} {unit}")

    # 3. Step 2: QoS Policy Enrichment
    qos_profile = qos_engine.derive_qos_profile(sample_msg)
    enriched_msg = dict(sample_msg)
    enriched_msg["qos_profile"] = qos_profile

    print("\n" + "-" * 80)
    print("  [STEP 2 OUTPUT] QoS POLICY PROFILE (qos_policies.json SLA derivation)")
    print("-" * 80)
    print(json.dumps(qos_profile, indent=2))

    # 4. Step 3: State Observer Probing
    raw_state = observer.build_state(enriched_msg, attempt_count=1)

    print("\n" + "-" * 80)
    print("  [STEP 3 OUTPUT] STATE OBSERVER RUNTIME OBSERVATION (System Telemetry)")
    print("-" * 80)
    print(json.dumps(raw_state, indent=2, default=str))

    # 5. Step 4: 22-Feature Normalized Tensor Encoding
    state_vector = encoder.encode(raw_state)

    print("\n" + "-" * 80)
    print("  [STEP 4 OUTPUT] 22-FEATURE NORMALIZED STATE VECTOR s_t in [0.0, 1.0]")
    print("-" * 80)
    print(f"{'Idx':<5} | {'Feature Name':<28} | {'Normalized Value':<18} | {'Raw Meaning'}")
    print("-" * 80)
    for i, (name, val) in enumerate(zip(encoder.FEATURE_NAMES, state_vector), 1):
        meaning = ""
        if "size" in name:
            meaning = f"{raw_state['message'].get('data_size_bytes', 0)} bytes"
        elif "priority" in name:
            meaning = f"Priority {qos_profile.get('priority')} (1=Critical)"
        elif "deadline" in name and "ratio" not in name:
            meaning = f"{qos_profile.get('deadline_ms')} ms deadline"
        elif "reliability" in name:
            meaning = f"{qos_profile.get('reliability') * 100:.1f}% target"
        elif "cpu" in name:
            meaning = f"{raw_state['gateway'].get('cpu_percent')}% CPU load"
        elif "mem" in name:
            meaning = f"{raw_state['gateway'].get('memory_percent')}% RAM load"
        elif "avail" in name:
            proto = name.split('_')[0].upper()
            meaning = "Available" if val > 0.5 else "Offline/Closed"
        elif "latency" in name:
            meaning = f"{raw_state['network'].get('measured_rtt_ms')} ms RTT"
        elif "loss" in name:
            meaning = f"{raw_state['network'].get('estimated_loss_rate') * 100:.1f}% drop"

        print(f"[{i:02d}] | {name:<28} | {val:<18.4f} | {meaning}")
    print("=" * 80)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Inspect QoS & StateObserver output")
    parser.add_argument("--domain", default="oaq_l_03", help="Domain name (e.g. oaq_l_03, wf_test1)")
    parser.add_argument("--field", default="CH4", help="Sensor field (e.g. CH4, PM2.5, flow_rate)")
    parser.add_argument("--value", default=48.5, type=float, help="Sensor numerical value")
    parser.add_argument("--unit", default="ppm", help="Sensor unit")
    args = parser.parse_args()

    run_inspection(domain=args.domain, field=args.field, value=args.value, unit=args.unit)

