import unittest
from pathlib import Path
from qos_module import QoSError, load_policies, validate_canonical_message, enrich_message

BASE = Path(__file__).resolve().parent
POLICIES = load_policies(BASE / "qos_policies.json")
def msg():
    return {"observation_id":"urn:test:1","protocol":"OPC_UA","domain":"air_quality",
            "timestamp":"2026-10-05T11:10:41.764Z","value":18.42}

class Tests(unittest.TestCase):
    def test_valid_message(self):
        validate_canonical_message(msg())
    def test_missing_field_rejected(self):
        m=msg(); del m["observation_id"]
        with self.assertRaises(QoSError): validate_canonical_message(m)
    def test_bad_timestamp_rejected(self):
        m=msg(); m["timestamp"]="bad"
        with self.assertRaises(QoSError): validate_canonical_message(m)
    def test_enrichment(self):
        result=enrich_message(msg(), POLICIES)
        self.assertEqual(result["qos"]["message_category"], "ROUTINE_TELEMETRY")
        self.assertGreater(result["measurements"]["payload_size_bytes"], 0)
    def test_explicit_alarm(self):
        result=enrich_message(msg(), POLICIES, {"event_type":"THRESHOLD_EXCEEDED"})
        self.assertEqual(result["qos"]["message_category"], "CRITICAL_ALARM")
    def test_unknown_category_rejected(self):
        with self.assertRaises(QoSError):
            enrich_message(msg(), POLICIES, {"message_category":"UNKNOWN"})
if __name__ == "__main__":
    unittest.main(verbosity=2)
