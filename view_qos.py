import json
from kafka import KafkaConsumer
from qos_module import load_policies
from kafka_adapter import process_kafka_record

policies = load_policies("qos_policies.json")
consumer = KafkaConsumer(
    "city.telemetry.semantic",
    bootstrap_servers="192.168.0.21:9092",
    auto_offset_reset="latest",
    value_deserializer=lambda m: json.loads(m.decode("utf-8"))
)

print(">>> Listening to live Kafka stream city.telemetry.semantic...")
print(">>> Printing derived QoS Profile results in real time (Ctrl+C to stop):\n")

for record in consumer:
    raw = record.value
    res = process_kafka_record(raw, policies)
    qos = res["enriched_message"]["qos"]
    
    print("=" * 65)
    print(f"SENSOR: {raw.get('field_name')} = {raw.get('value')} {raw.get('unit')} (Domain: {raw.get('domain')})")
    print("-" * 65)
    print("QoS PROFILE (RESULT OF QoS MODULE):")
    print(json.dumps(qos, indent=2))
    print("=" * 65 + "\n")
