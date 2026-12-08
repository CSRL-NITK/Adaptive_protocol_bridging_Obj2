import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import objective2_consumer


class OfflineConsumerTests(unittest.TestCase):
    def setUp(self):
        self.temp_dir = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp_dir.cleanup)
        self.temp_path = Path(self.temp_dir.name)

        self.input_file = self.temp_path / "input.jsonl"
        self.processed_file = self.temp_path / "offline_processed.jsonl"
        self.rejected_file = self.temp_path / "offline_rejected.jsonl"

        self.output_patch = patch.multiple(
            objective2_consumer,
            LOG_DIR=self.temp_path,
        )
        self.output_patch.start()
        self.addCleanup(self.output_patch.stop)

        self.valid_record = {
            "original_record": {
                "source_id": "hydroponics_onem2m",
                "station_id": "hydroponics_onem2m",
                "domain": "hydroponics",
                "field": "water_temperature",
                "field_name": "water_temperature",
                "canonical_uri": "https://example.org/temperature",
                "concept_uri": "https://example.org/temperature",
                "unit": "degC",
                "value": 24.64,
                "timestamp": "2026-10-27T13:45:59",
                "protocol": "oneM2M / MQTT",
            }
        }

    def write_lines(self, records):
        with self.input_file.open("w", encoding="utf-8") as file:
            for record in records:
                if isinstance(record, str):
                    file.write(record + "\n")
                else:
                    file.write(json.dumps(record) + "\n")

    def test_offline_processes_valid_record(self):
        self.write_lines([self.valid_record])

        objective2_consumer.run_offline(self.input_file, 1)

        rows = [
            json.loads(line)
            for line in self.processed_file.read_text().splitlines()
        ]
        self.assertEqual(len(rows), 1)
        self.assertEqual(
            rows[0]["qos_enriched_message"]["qos"]["message_category"],
            "ROUTINE_TELEMETRY",
        )
        self.assertFalse(self.rejected_file.exists())

    def test_malformed_json_is_rejected(self):
        self.write_lines(["{invalid json"])

        objective2_consumer.run_offline(self.input_file, 1)

        rows = [
            json.loads(line)
            for line in self.rejected_file.read_text().splitlines()
        ]
        self.assertEqual(len(rows), 1)
        self.assertIn("error", rows[0])

    def test_invalid_observation_is_rejected(self):
        bad = json.loads(json.dumps(self.valid_record))
        bad["original_record"].pop("value")
        self.write_lines([bad])

        objective2_consumer.run_offline(self.input_file, 1)

        rows = [
            json.loads(line)
            for line in self.rejected_file.read_text().splitlines()
        ]
        self.assertEqual(len(rows), 1)

    def test_max_messages_is_respected(self):
        self.write_lines([self.valid_record] * 4)

        objective2_consumer.run_offline(self.input_file, 2)

        rows = self.processed_file.read_text().splitlines()
        self.assertEqual(len(rows), 2)

    def test_offline_mode_does_not_create_kafka_consumer(self):
        self.write_lines([self.valid_record])

        with patch.object(
            objective2_consumer,
            "KafkaConsumer",
            side_effect=AssertionError("Kafka must not be accessed"),
        ):
            objective2_consumer.run_offline(self.input_file, 1)

        self.assertEqual(len(self.processed_file.read_text().splitlines()), 1)

    def test_missing_input_fails_cleanly(self):
        missing = self.temp_path / "missing.jsonl"

        with self.assertRaises(FileNotFoundError):
            objective2_consumer.run_offline(missing, 1)

    def test_output_does_not_overwrite_input(self):
        self.write_lines([self.valid_record])
        original_contents = self.input_file.read_text()

        objective2_consumer.run_offline(self.input_file, 1)

        self.assertEqual(self.input_file.read_text(), original_contents)


if __name__ == "__main__":
    unittest.main(verbosity=2)
