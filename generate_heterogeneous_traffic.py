"""
Heterogeneous IoT/IIoT Traffic Generator for Objective 2 Training.
Publishes a balanced, multi-domain dataset to Kafka topic 'city.telemetry.semantic'
incorporating all 5 domains, diverse QoS classes, and fresh timestamps.
"""

import json
import time
from datetime import datetime, timezone
from kafka import KafkaProducer


KAFKA_BOOTSTRAP = "192.168.0.21:9092"
TOPIC = "city.telemetry.semantic"


# Domain profiles reflecting heterogeneous IoT and IIoT verticals
DOMAINS = [
    {
        "domain": "air_quality",
        "vertical": "Smart City Environmental IoT",
        "fields": [("PM2.5", "ug/m3", 15.0, 65.0), ("NO2", "ppb", 10.0, 45.0), ("CO", "ppm", 0.5, 3.5)],
        "application_class": "ENVIRONMENTAL_MONITORING",
        "criticality": "normal",
        "latency_sensitivity": "medium",
        "deadline_ms": 1500.0,
        "min_reliability": 0.98,
        "supported_protocols": ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
    },
    {
        "domain": "smart_water",
        "vertical": "Municipal Utility IoT",
        "fields": [("flow_rate", "L/min", 12.0, 55.0), ("turbidity", "NTU", 0.8, 4.2), ("pH", "pH", 6.8, 7.8)],
        "application_class": "ROUTINE_TELEMETRY",
        "criticality": "normal",
        "latency_sensitivity": "low",
        "deadline_ms": 3000.0,
        "min_reliability": 0.95,
        "supported_protocols": ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
    },
    {
        "domain": "hydroponics",
        "vertical": "Smart Agriculture IoT",
        "fields": [("nutrient_temp", "degC", 18.0, 24.0), ("EC", "mS/cm", 1.2, 2.5), ("water_level", "cm", 15.0, 40.0)],
        "application_class": "TIME_SENSITIVE_MONITORING",
        "criticality": "medium",
        "latency_sensitivity": "medium",
        "deadline_ms": 1000.0,
        "min_reliability": 0.98,
        "supported_protocols": ["HTTP", "MQTT", "COAP"],
    },
    {
        "domain": "wf_test1",
        "vertical": "Industrial Process Flow IIoT",
        "fields": [("inlet_pressure", "bar", 2.5, 8.0), ("valve_position", "%", 10.0, 90.0), ("differential_flow", "m3/h", 5.0, 30.0)],
        "application_class": "INDUSTRIAL_AUTOMATION",
        "criticality": "high",
        "latency_sensitivity": "high",
        "deadline_ms": 500.0,
        "min_reliability": 0.999,
        "supported_protocols": ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
    },
    {
        "domain": "oaq_l_03",
        "vertical": "Hazardous Gas Safety & Emergency Alarms",
        "fields": [("CH4", "ppm", 25.0, 80.0), ("combustible_gas_alarm", "LEL%", 10.0, 60.0)],
        "application_class": "CRITICAL_ALARM",
        "criticality": "critical",
        "latency_sensitivity": "high",
        "deadline_ms": 250.0,
        "min_reliability": 0.9999,
        "supported_protocols": ["HTTP", "MQTT", "AMQP", "COAP", "OPCUA"],
    },
]


def utc_now():
    return datetime.now(timezone.utc).isoformat()


def main(total_messages_per_domain: int = 20):
    print("=" * 80)
    print("OBJECTIVE 2: HETEROGENEOUS IoT / IIoT KAFKA TRAFFIC GENERATOR")
    print("=" * 80)
    print(f"Target Kafka Broker : {KAFKA_BOOTSTRAP}")
    print(f"Target Topic        : {TOPIC}")
    print(f"Domains Covered     : {[d['domain'] for d in DOMAINS]} (5 Verticals)")
    print(f"Messages per Domain : {total_messages_per_domain} ({len(DOMAINS) * total_messages_per_domain} total)")
    print("=" * 80)

    try:
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BOOTSTRAP],
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )
    except Exception as e:
        print(f"[ERROR] Could not connect to Kafka broker at {KAFKA_BOOTSTRAP}: {e}")
        return

    count = 0
    start_time = time.time()

    # Interleave domains so the training sees a rich, diverse stream across episodes
    for round_idx in range(total_messages_per_domain):
        for profile in DOMAINS:
            import random
            field_info = random.choice(profile["fields"])
            field_name, unit, min_val, max_val = field_info
            val = round(random.uniform(min_val, max_val), 2)

            now_iso = utc_now()
            msg_id = f"obs_{profile['domain']}_{field_name}_{int(time.time()*1000)}_{round_idx}"

            message = {
                "observation_id": msg_id,
                "protocol": "Kafka",
                "domain": profile["domain"],
                "vertical": profile["vertical"],
                "field_name": field_name,
                "field": field_name,
                "timestamp": now_iso,
                "value": val,
                "unit": unit,
                "application_requirements": {
                    "application_class": profile["application_class"],
                    "criticality": profile["criticality"],
                    "latency_sensitivity": profile["latency_sensitivity"],
                    "deadline_ms": profile["deadline_ms"],
                    "min_reliability": profile["min_reliability"],
                    "supported_protocols": profile["supported_protocols"],
                }
            }

            producer.send(TOPIC, message)
            count += 1
            if count % 10 == 0:
                print(f"  [{count:3d}/{len(DOMAINS) * total_messages_per_domain}] Emitted: {profile['domain']:<12} | {field_name:<20} | deadline={profile['deadline_ms']}ms")

    producer.flush()
    producer.close()
    elapsed = time.time() - start_time
    print("=" * 80)
    print(f"Successfully generated and pushed {count} heterogeneous records in {elapsed:.2f}s!")
    print("=" * 80)


if __name__ == "__main__":
    import sys
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 20
    main(total_messages_per_domain=n)
