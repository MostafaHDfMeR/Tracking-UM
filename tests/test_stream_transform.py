"""The Bronze parsing transform on local Spark: no Kafka, MinIO or JARs needed."""
import os
import sys
import unittest
from datetime import datetime
from pyspark.sql import SparkSession
from spark_jobs.stream_bronze import to_bronze

class Transform(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)  # même Python côté workers
        cls.spark = (SparkSession.builder.master("local[1]")
                     .config("spark.sql.session.timeZone", "UTC").getOrCreate())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def test_good_and_bad_messages(self):
        good = b'{"event_id": "0-1_20260105T00", "event_time": "2026-01-05T00:00:00", "tti": 1.2}'
        rows = [(bytearray(v), "traffic_events", 0, i, datetime(2026, 1, 1))
                for i, v in enumerate([good, b"not json"])]
        source = self.spark.createDataFrame(
            rows, "value binary, topic string, partition int, offset long, timestamp timestamp")
        out = to_bronze(source).orderBy("kafka_offset").collect()
        self.assertEqual(len(out), 2)  # nothing is dropped
        self.assertEqual((out[0]["event_id"], out[0]["tti"]), ("0-1_20260105T00", 1.2))
        self.assertEqual((out[1]["raw_value"], out[1]["event_id"]), ("not json", None))
        self.assertTrue(all(r["source_system"] == "kafka_replay" and r["ingestion_timestamp"] for r in out))

if __name__ == "__main__":
    unittest.main()
