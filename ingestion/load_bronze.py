"""Batch load: local Parquet -> Delta tables in s3a://bronze. Safe to re-run (overwrite)."""
from pyspark.sql import functions as F
from config import settings as s
from spark_jobs.common.spark_session import get_spark

SOURCES = [
    *[(s.MENDELEY_PARQUET / f"{n}.parquet", f"mendeley/{n}", "mendeley_xlsx")
      for n in ("traffic", "population", "stations", "roads", "land_use")],
    (s.OSM_DIR / "roads.parquet", "osm/roads", "osm_geofabrik"),
    (s.OSM_DIR / "transport.parquet", "osm/transport", "osm_geofabrik"),
    (s.OSM_DIR / "railways.parquet", "osm/railways", "osm_geofabrik"),
]

missing = [str(p) for p, _, _ in SOURCES if not p.exists()]
if missing:
    raise SystemExit(f"Missing files: {missing}")

spark = get_spark("bronze-batch")
for path, table, source in SOURCES:
    df = (spark.read.parquet(path.as_uri())
          .withColumn("ingestion_timestamp", F.current_timestamp())
          .withColumn("source_system", F.lit(source)))
    target = f"{s.BRONZE}/{table}"
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target)
    print(f"{table}: {spark.read.format('delta').load(target).count()} rows")
spark.stop()
