import json
import sys

from qos_module import QoSError, load_policies
from kafka_adapter import process_kafka_record

POLICY_FILE = "qos_policies.json"


def main():
    policies = load_policies(POLICY_FILE)
    passed = 0
    failed = 0

    for line_number, line in enumerate(sys.stdin, start=1):
        line = line.strip()

        if not line:
            continue

        try:
            raw_message = json.loads(line)

            result = process_kafka_record(
                raw_message=raw_message,
                policies=policies,
            )

            enriched = result["enriched_message"]
            qos = enriched["qos"]

            print(json.dumps({
                "record": line_number,
                "status": "PASS",
                "domain": raw_message.get("domain"),
                "field": raw_message.get("field_name"),
                "message_id": enriched.get("message_id"),
                "category": qos.get("message_category"),
                "priority": qos.get("priority"),
                "deadline_ms": qos.get("deadline_ms"),
            }))

            passed += 1

        except (json.JSONDecodeError, QoSError, KeyError, TypeError, ValueError) as exc:
            print(json.dumps({
                "record": line_number,
                "status": "FAIL",
                "error": str(exc),
            }))
            failed += 1

    print(f"\nValidation summary: passed={passed}, failed={failed}")


if __name__ == "__main__":
    main()
