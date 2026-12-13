"""Event contract, synthetic calendar and bounded batch, without a broker."""
import json
import sys
import unittest
from datetime import datetime, timedelta
from unittest.mock import patch
from config import settings as s
from ingestion import producer
from ingestion.mendeley import find_workbook, read_traffic
from spark_jobs.stream_bronze import SCHEMA

class Events(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.monday = datetime.fromisoformat(s.REFERENCE_MONDAY)
        df = read_traffic(find_workbook(s.MENDELEY_DIR))
        cls.events = [producer.to_event(r, cls.monday) for r in df.itertuples()]

    def test_contract_matches_stream_schema(self):
        self.assertEqual(set(self.events[0]), {f.name for f in SCHEMA})

    def test_event_id_unique(self):
        self.assertEqual(len({e["event_id"] for e in self.events}), len(self.events))

    def test_synthetic_week(self):
        times = [datetime.fromisoformat(e["event_time"]) for e in self.events]
        self.assertEqual(min(times), self.monday)
        self.assertEqual(max(times), self.monday + timedelta(days=6, hours=23))

    def test_no_personal_fields(self):
        banned = {"name", "user_id", "phone", "plate", "vehicle_id", "device_id", "trace_id"}
        self.assertFalse(banned & set(self.events[0]))

    def test_bounded_batch(self):
        sent = []

        class Future:
            def get(self, timeout=None):
                return None

        class FakeProducer:
            def __init__(self, **kwargs): pass
            def send(self, topic, key, value):
                sent.append(json.loads(value))
                return Future()
            def flush(self): pass
            def close(self): pass

        argv = ["producer", "--max-hours", "2", "--speed", "0"]
        with patch.object(producer, "KafkaProducer", FakeProducer), patch.object(sys, "argv", argv):
            producer.main()
        self.assertEqual(len(sent), 880)
        self.assertEqual(len({e["event_time"] for e in sent}), 2)

if __name__ == "__main__":
    unittest.main()
