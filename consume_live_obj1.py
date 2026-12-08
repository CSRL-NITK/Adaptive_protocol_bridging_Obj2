"""Consume live messages from Objective 1 Kafka topic, adapt QoS dynamically, and observe state.
Zero hardcoding: every value is directly read from Kafka or computed via formulas.
"""
import argparse
import json
import logging
import time
from datetime import datetime, timezone
from pathlib import Path

from kafka import KafkaConsumer

from kafka_adapter import process_kafka_record
from qos_module import load_policies
from state_observer import observe_state
from state_encoder import StateEncoder

BOOTSTRAP_SERVERS = ["192.168.0.21:9092"]
TOPIC = "city.telemetry.semantic"
PATH_ENDPOINTS = {
    "PATH1": {"host": "10.42.0.96", "port": 18080},
    "PATH2": {"host": "10.43.0.91", "port": 18080},
}

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")


def main():
    parser = argparse.ArgumentParser(description="Consume live messages from Objective 1 Kafka topic.")
    parser.add_argument(
        "--from-beginning", action="store_true",
        help="Read from the beginning of the topic instead of waiting for new messages"
    )
    parser.add_argument(
        "--max-messages", type=int, default=5,
        help="Maximum messages to consume before stopping (default: 5)"
    )
    args = parser.parse_args()

    base_dir = Path(__file__).resolve().parent
    policies = load_policies(str(base_dir / "qos_policies.json"))
    encoder = StateEncoder()

    offset_mode = "earliest" if args.from_beginning else "latest"
    logging.info("Connecting to Kafka broker at %s (offset=%s)...", BOOTSTRAP_SERVERS, offset_mode)

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=f"obj2-live-verifier-{int(time.time()*1000)}",
        auto_offset_reset=offset_mode,
        enable_auto_commit=False,
        consumer_timeout_ms=15000,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
    )

    logging.info("Subscribed to live topic '%s'. Waiting for Objective 1 messages...", TOPIC)
    print("=" * 80)
    print(f"LISTENING FOR LIVE OBJECTIVE 1 MESSAGES ON KAFKA TOPIC: {TOPIC} (Mode: {offset_mode})")
    print("=" * 80)

    count = 0
    try:
        for record in consumer:
            count += 1
            raw_msg = record.value
            record_id = f"{record.topic}:{record.partition}:{record.offset}"

            print("\n" + "#" * 80)
            print(f"MESSAGE #{count} RECEIVED FROM KAFKA [Partition: {record.partition}, Offset: {record.offset}]")
            print("#" * 80)

            # 1. SHOW RAW OBJECTIVE 1 PAYLOAD
            print("\n[STEP 1] RAW OBJECTIVE 1 MESSAGE FROM KAFKA:")
            print(json.dumps(raw_msg, indent=2, default=str))

            # 2. ADAPT AND ENRICH DYNAMICALLY
            result = process_kafka_record(raw_msg, policies, record_id=record_id)
            enriched = result["enriched_message"]
            qos = enriched["qos"]
            measurements = enriched["measurements"]

            print("\n[STEP 2] DYNAMICALLY COMPUTED QoS PROFILE (ZERO HARDCODING):")
            print(json.dumps(qos, indent=2))
            print(f"  * Priority: {qos.get('priority')} (derived from criticality & latency sensitivity)")
            print(f"  * Deadline: {qos.get('deadline_ms')} ms (extracted directly from Objective 1)")
            print(f"  * Min Reliability: {qos.get('min_reliability')} (extracted directly from Objective 1)")
            print(f"  * Application Type: {qos.get('application_type')} (mapped from application_class)")
            print(f"  * Retry Budget: {qos.get('retry_budget')} (calculated via ceil(ln(1-R)/ln(0.10)))")
            print(f"  * Expiry: {qos.get('expiry_ms')} ms (calculated via 2.0 * deadline_ms)")
            print(f"  * Wire Payload Size: {measurements.get('payload_size_bytes')} bytes (measured UTF-8 compact bytes)")

            # 3. OBSERVE LIVE RUNTIME STATE
            state = observe_state(
                message=enriched,
                gateway_host_ip="192.168.0.21",
                path_endpoints=PATH_ENDPOINTS,
            )

            msg_state = state["message_state"]
            gw_state = state["gateway_state"]
            net_state = state["network_state"]

            print("\n[STEP 3] LIVE STATE OBSERVER METRICS:")
            print(f"  * Message Status: {msg_state.get('status')}")
            print(f"  * In-Flight Age: {msg_state.get('message_age_ms')} ms (live clock - generation timestamp)")
            print(f"  * Deadline Remaining: {msg_state.get('deadline_remaining_ms')} ms (deadline_ms - age_ms)")
            print(f"  * Gateway Host CPU: {gw_state.get('cpu_percent')}% (measured via /proc/stat)")
            print(f"  * Gateway Host Memory: {gw_state.get('memory_percent')}% (measured via /proc/meminfo)")
            print(f"  * Path 1 (10.42.0.96) RTT: {net_state.get('path1_rtt_ms')} ms | Available: {net_state.get('path1_available')}")
            print(f"  * Path 2 (10.43.0.91) RTT: {net_state.get('path2_rtt_ms')} ms | Available: {net_state.get('path2_available')}")

            # 4. 24-DIMENSIONAL ENCODED STATE VECTOR
            state["qos"] = qos
            encoded_vector = encoder.encode(state, elapsed_ms=0.0)
            print("\n[STEP 4] 24-FEATURE ENCODED STATE VECTOR FOR DDQN AGENT:")
            print(f"  Length: {len(encoded_vector)} features")
            print(f"  Values: {[round(x, 4) for x in encoded_vector]}")
            print("=" * 80)

            if count >= args.max_messages:
                print(f"\nCaptured {args.max_messages} live messages from Kafka. Done.")
                break

        if count == 0:
            print("\nNo messages received within the timeout.")
            print("Tip: If Objective 1 is not actively publishing right now, run with --from-beginning to inspect previous messages:")
            print("     python consume_live_obj1.py --from-beginning")

    except KeyboardInterrupt:
        print("\nConsumer stopped by user.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
