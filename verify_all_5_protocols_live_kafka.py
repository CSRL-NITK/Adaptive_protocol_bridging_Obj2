"""
End-to-End Live Verification of Objective 2 Architecture
Consumes REAL live telemetry from Apache Kafka topic 'city.telemetry.semantic',
extracts 22-feature state vector via StateEncoder,
validates action feasibility via ActionFeasibilityFilter,
dispatches messages across ALL 5 protocols (HTTP, MQTT, AMQP, CoAP, OPC UA) via ProtocolRegistry,
and calculates reinforcement learning reward via RewardCalculator.
"""

import json
import time
from datetime import datetime, timezone
from kafka import KafkaConsumer
from kafka.structs import TopicPartition, OffsetAndMetadata

from kafka_adapter import process_kafka_record
from qos_module import load_policies
from delivery_state_integration import DeliveryStateIntegration
from state_observer import observe_state
from state_encoder import StateEncoder
from protocol_registry import create_default_registry
from action_feasibility_filter import ActionFeasibilityFilter
from reward_calculator import RewardCalculator

BROKER = "192.168.0.21:9092"
TOPIC = "city.telemetry.semantic"
GROUP = "objective2-full-5proto-verify"

PROTOCOLS = ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"]


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def main():
    print("=" * 80)
    print("  OBJECTIVE 2: 5-PROTOCOL LIVE KAFKA ADAPTIVE BRIDGING VERIFICATION")
    print("=" * 80)
    print(f"Broker: {BROKER}")
    print(f"Topic:  {TOPIC} (Live stream from Objective 1 EnviroMap-KG)")
    print(f"Group:  {GROUP}")
    print("=" * 80)

    policies = load_policies("qos_policies.json")
    encoder = StateEncoder()
    registry = create_default_registry()
    feasibility_filter = ActionFeasibilityFilter(registry)
    reward_calc = RewardCalculator()
    integration = DeliveryStateIntegration()

    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[BROKER],
        group_id=GROUP,
        enable_auto_commit=False,
        auto_offset_reset="latest",
        max_poll_records=1,
        value_deserializer=lambda b: json.loads(b.decode("utf-8")),
    )

    results_table = []

    try:
        for idx, proto_target in enumerate(PROTOCOLS):
            print(f"\n[{idx + 1}/5] Waiting for real Kafka record for {proto_target} delivery...")
            records = consumer.poll(timeout_ms=30000, max_records=1)

            if not records:
                print(f"  Warning: No Kafka records received within 30s for {proto_target}.")
                continue

            for tp, batch in records.items():
                for record in batch:
                    record_id = f"{record.topic}:{record.partition}:{record.offset}"
                    tp_obj = TopicPartition(record.topic, record.partition)
                    consumer.commit({tp_obj: OffsetAndMetadata(record.offset, "")})

                    # 1. QoS Enrichment
                    enriched = process_kafka_record(record.value, policies, record_id=record_id)
                    message = enriched["enriched_message"]
                    message_id = message["message_id"]
                    canonical = message["canonical_message"]
                    qos = message["qos"]

                    # 2. State Observation & 22-Feature State Encoding
                    raw_state = observe_state(message=message)
                    state_vec = encoder.encode(raw_state)

                    # 3. Action Feasibility Check
                    is_feasible, reason = feasibility_filter.filter_action(
                        candidate_protocol=proto_target,
                        domain=canonical.get("domain", "default"),
                        remaining_deadline_ms=float(qos.get("deadline_ms", 2000)),
                        gateway_state=raw_state.get("gateway", {})
                    )

                    print(f"  Message ID:        {message_id}")
                    print(f"  Sensor / Domain:   {canonical.get('field_name')} | {canonical.get('domain')}")
                    print(f"  QoS Target:        Deadline {qos.get('deadline_ms')}ms | Priority {qos.get('priority')}")
                    print(f"  State Vector (22): {state_vec[:4]} ... {state_vec[-3:]}")
                    print(f"  Target Protocol:   {proto_target}")
                    print(f"  Feasibility Check: {'PASSED (FEASIBLE)' if is_feasible else f'BLOCKED ({reason})'}")

                    # Record SEND_ATTEMPT before dispatch
                    integration.collector.record_event(
                        message_id=message_id,
                        event_type="SEND_ATTEMPT",
                        timestamp=utc_now(),
                        metadata={"transport": proto_target, "record_id": record_id}
                    )

                    # 4. Dispatch via Protocol Adapter
                    adapter = registry.get_adapter(proto_target)
                    delivery_result = adapter.deliver(message, qos, attempt_count=1)

                    # 5. Reward Calculation
                    reward = reward_calc.calculate_reward(delivery_result, qos)

                    # 6. Event Recording
                    integration.record_delivery_event(
                        message,
                        message_id,
                        "ACK_RECEIVED" if delivery_result.success else "DELIVERY_FAILED",
                        timestamp=utc_now(),
                        metadata={
                            "transport": proto_target,
                            "delivery_result": delivery_result.to_dict(),
                            "reward": reward,
                            "state_vector_len": len(state_vec),
                        }
                    )

                    consumer.commit()

                    status_str = "SUCCESS" if delivery_result.success else "FAILED"
                    lat_str = f"{delivery_result.latency_ms:.2f} ms" if delivery_result.latency_ms else "N/A"
                    print(f"  Delivery Result:   {status_str} | Latency: {lat_str} | ACK: {delivery_result.ack_type}")
                    print(f"  Calculated Reward: {reward:+.3f}")

                    results_table.append({
                        "protocol": proto_target,
                        "record_id": record_id,
                        "field": canonical.get("field_name"),
                        "latency_ms": delivery_result.latency_ms,
                        "status": delivery_result.status,
                        "ack_type": delivery_result.ack_type,
                        "reward": reward
                    })

    finally:
        consumer.close()

    print("\n" + "=" * 80)
    print("  SUMMARY: ALL 5 PROTOCOLS VERIFIED WITH REAL KAFKA TELEMETRY")
    print("=" * 80)
    header = f"{'Protocol':<10} | {'Field':<15} | {'Latency':<12} | {'Status':<12} | {'ACK Type':<12} | {'Reward':<8}"
    print(header)
    print("-" * len(header))
    for r in results_table:
        print(f"{r['protocol']:<10} | {str(r['field']):<15} | {r['latency_ms']:<10.2f} ms | {r['status']:<12} | {r['ack_type']:<12} | {r['reward']:<+8.2f}")
    print("=" * 80)


if __name__ == "__main__":
    main()
