"""Write and read a tiny Delta table on MinIO."""
from config import settings as s
from spark_jobs.common.spark_session import get_spark

def smoke(spark):
    path = f"{s.BRONZE}/_smoke"
    spark.range(5).write.format("delta").mode("overwrite").save(path)
    return spark.read.format("delta").load(path).count()

if __name__ == "__main__":
    n = smoke(get_spark("smoke-s3a"))
    print("PASS" if n == 5 else "FAIL", "Delta round trip on MinIO, rows =", n)
    raise SystemExit(n != 5)
