"""Live checks against the running stack. Non-destructive: it only appends replayed hours."""
import json
import subprocess
import sys
import time
import urllib.request
from kafka import KafkaConsumer, TopicPartition
from pyspark.sql import functions as F
from config import settings as s
from scripts.smoke_s3a import smoke
from spark_jobs import stream_bronze
from spark_jobs.common.spark_session import get_spark

BATCH = 880  # 2 hours x 440 trajectories

def check(ok, label, detail=""):
    print(f"{'PASS' if ok else 'FAIL'}  {label}  {detail}", flush=True)
    if not ok:
        sys.exit(1)

def offsets():
    consumer = KafkaConsumer(bootstrap_servers=s.KAFKA_BOOTSTRAP)
    partitions = consumer.partitions_for_topic(s.KAFKA_TOPIC)
    check(bool(partitions), "topic exists", f"create {s.KAFKA_TOPIC} with kafka-topics")
    tps = [TopicPartition(s.KAFKA_TOPIC, p) for p in partitions]
    begin = sum(consumer.beginning_offsets(tps).values())
    end = sum(consumer.end_offsets(tps).values())
    consumer.close()
    return begin, end

def last_message():
    consumer = KafkaConsumer(bootstrap_servers=s.KAFKA_BOOTSTRAP, enable_auto_commit=False)
    tp = TopicPartition(s.KAFKA_TOPIC, 0)
    consumer.assign([tp])
    consumer.seek(tp, consumer.end_offsets([tp])[tp] - 1)
    records = consumer.poll(timeout_ms=10000).get(tp, [])
    consumer.close()
    return json.loads(records[-1].value) if records else {}

def replay():
    subprocess.run([sys.executable, "-m", "ingestion.producer", "--max-hours", "2", "--speed", "0"], check=True)

def table_stats(spark):
    df = spark.read.format("delta").load(f"{s.BRONZE}/kafka/traffic_events")
    return df.agg(F.count("*").alias("rows"), F.countDistinct("event_id").alias("events"),
                  F.countDistinct("kafka_partition", "kafka_offset").alias("offsets"),
                  F.sum(F.col("event_id").isNull().cast("int")).alias("unparsed")).first()

def rest(path):
    with urllib.request.urlopen(s.CONNECT_URL + path, timeout=10) as response:
        return json.load(response)

def check_connect(spark, expected):
    try:
        plugins = [p["class"] for p in rest("/connector-plugins")]
        if "io.confluent.connect.s3.S3SinkConnector" not in plugins:
            print("SKIP  S3 sink plugin not installed: Delta path is complete, JSON archive pending")
            return
        if "s3-sink-bronze" not in rest("/connectors"):
            print("SKIP  plugin present but connector not registered")
            return
        status = rest("/connectors/s3-sink-bronze/status")
    except OSError as exc:
        print(f"SKIP  Kafka Connect unreachable ({exc})")
        return
    states = [status["connector"]["state"]] + [t["state"] for t in status["tasks"]]
    check(len(states) > 1 and set(states) == {"RUNNING"}, "connector and task RUNNING", str(states))
    count = 0
    for _ in range(12):  # files rotate every 60 s
        try:
            count = (spark.read.option("recursiveFileLookup", "true")
                     .json(f"{s.BRONZE}/kafka_raw_json/{s.KAFKA_TOPIC}").count())
        except Exception:
            pass
        if count >= expected:
            break
        time.sleep(10)
    check(count >= expected, "JSON archive holds every message", f"{count} >= {expected}")

def main():
    spark = get_spark("integration-test")
    check(smoke(spark) == 5, "S3A + Delta round trip")
    _, before = offsets()
    replay()
    begin, after = offsets()
    check(after - before == BATCH, "Kafka received the bounded batch", f"{after - before}")
    check({"event_id", "event_time", "tti"} <= set(last_message()), "last message is a valid event")

    stream_bronze.run(spark, once=True)
    first = table_stats(spark)
    check(first["rows"] == first["offsets"], "no offset written twice", str(first.asDict()))
    check(first["rows"] >= after - begin, "stream drained the topic", f"{first['rows']} rows")
    check(first["unparsed"] == 0, "every payload parsed")
    stream_bronze.run(spark, once=True)
    check(table_stats(spark)["rows"] == first["rows"], "second run adds nothing (checkpoint works)")

    replay()
    stream_bronze.run(spark, once=True)
    second = table_stats(spark)
    check(second["rows"] - first["rows"] == BATCH and second["events"] == first["events"],
          "a second replay duplicates events in Bronze, as designed", str(second.asDict()))
    _, end = offsets()
    check_connect(spark, end - begin)
    spark.stop()

if __name__ == "__main__":
    main()
