"""Speed path: Kafka traffic_events -> Delta s3a://bronze/kafka/traffic_events."""
import argparse
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType
from config import settings as s
from spark_jobs.common.spark_session import get_spark

def fields(kind, names):
    return [StructField(n, kind) for n in names.split()]

SCHEMA = StructType(
    fields(StringType(), "event_id event_time commune")
    + fields(IntegerType(), "schema_version origin_point dest_point")
    + fields(DoubleType(), "origin_lat origin_lon dest_lat dest_lon distance_km travel_time_min tti"))

def to_bronze(kafka_df):
    """Keep the untouched payload next to the parsed columns; bad messages are not dropped."""
    return (kafka_df
        .select(F.col("value").cast("string").alias("raw_value"),
                F.col("topic").alias("kafka_topic"), F.col("partition").alias("kafka_partition"),
                F.col("offset").alias("kafka_offset"), F.col("timestamp").alias("kafka_timestamp"))
        .withColumn("e", F.from_json("raw_value", SCHEMA))
        .select("*", "e.*").drop("e")
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("ingestion_timestamp", F.current_timestamp())
        .withColumn("source_system", F.lit("kafka_replay")))

def run(spark, once):
    source = (spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", s.KAFKA_BOOTSTRAP)
        .option("subscribe", s.KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 5000)
        .load())
    writer = (to_bronze(source).writeStream.format("delta").outputMode("append")
        .option("checkpointLocation", f"{s.BRONZE}/_checkpoints/traffic_events"))
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime="10 seconds")
    writer.start(f"{s.BRONZE}/kafka/traffic_events").awaitTermination()

def main():
    p = argparse.ArgumentParser()
    p.add_argument("--once", action="store_true", help="drain the topic then stop")
    args = p.parse_args()
    run(get_spark("bronze-stream"), args.once)

if __name__ == "__main__":
    main()
