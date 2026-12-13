"""Row counts, schema and integrity checks on the Bronze tables."""
from pyspark.sql import functions as F
from config import settings as s
from spark_jobs.common.spark_session import get_spark

spark = get_spark("bronze-verify")
for table in ("mendeley/traffic", "mendeley/population", "mendeley/stations",
              "mendeley/roads", "mendeley/land_use", "osm/roads", "osm/transport", "osm/railways", "kafka/traffic_events"):
    try:
        df = spark.read.format("delta").load(f"{s.BRONZE}/{table}")
    except Exception as exc:
        print(f"{table}: NOT READABLE ({type(exc).__name__})")
        continue
    tech_nulls = df.filter(F.col("ingestion_timestamp").isNull() | F.col("source_system").isNull()).count()
    print(f"\n{table}: rows={df.count()} technical_nulls={tech_nulls}")
    if table.startswith("kafka"):
        df.printSchema()
        df.select(
            F.countDistinct("event_id").alias("distinct_events"),
            F.sum(F.col("event_id").isNull().cast("int")).alias("unparsed"),
            F.countDistinct("kafka_partition", "kafka_offset").alias("distinct_offsets"),
            F.min("event_time").alias("first"), F.max("event_time").alias("last"),
        ).show(truncate=False)
spark.stop()
