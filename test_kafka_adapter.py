import unittest

from kafka_adapter import adapt_kafka_message, process_kafka_record
from qos_module import load_policies


class KafkaAdapterTests(unittest.TestCase):
    def setUp(self):
        self.policies = load_policies("qos_policies.json")
        self.raw = {
            "source_id": "smart_water_water_station_01",
            "station_id": "smart_water_water_station_01",
            "domain": "smart_water",
            "field_name": "ph",
            "field": "ph",
            "concept_uri": "https://example.org/ph",
            "canonical_uri": "https://example.org/ph",
            "unit": "pH",
            "value": 7.22,
            "timestamp": "2026-10-26T14:27:43",
            "protocol": "Apache Kafka Auto-Discovered Stream",
            "routing_mode": "FAST_PATH",
            "latency_us": 8.7,
        }

    def test_field_mapping(self):
        adapted = adapt_kafka_message(self.raw, "test-topic:0:12")
        self.assertEqual(adapted["observation_id"], "test-topic:0:12")
        self.assertEqual(adapted["raw_field_name"], "ph")
        self.assertEqual(adapted["unit_label"], "pH")
        self.assertEqual(adapted["canonical_property_uri"],
                         "https://example.org/ph")

    def test_original_record_is_preserved(self):
        result = process_kafka_record(
            self.raw, self.policies, record_id="test-topic:0:12"
        )
        self.assertEqual(result["source_record"], self.raw)
        self.assertEqual(result["enriched_message"]["qos"]["message_category"],
                         "ROUTINE_TELEMETRY")

    def test_deterministic_fallback_id(self):
        first = adapt_kafka_message(self.raw)
        second = adapt_kafka_message(self.raw)
        self.assertEqual(first["observation_id"], second["observation_id"])

    def test_invalid_numeric_value_is_rejected(self):
        bad = dict(self.raw, value="7.22")
        with self.assertRaises(ValueError):
            process_kafka_record(bad, self.policies)

    def test_input_is_not_modified(self):
        original = dict(self.raw)
        adapt_kafka_message(self.raw, "test-topic:0:12")
        self.assertEqual(self.raw, original)


if __name__ == "__main__":
    unittest.main()
