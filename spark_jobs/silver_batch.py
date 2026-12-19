"""Silver batch : s3a://bronze/mendeley/traffic -> s3a://silver/traffic_batch."""
from datetime import date
from config import settings as s
from spark_jobs.common.silver import construire_silver, ecrire, observations_mendeley
from spark_jobs.common.spark_session import get_spark

def run(spark, fmt="delta", bronze=s.BRONZE, silver=s.SILVER):
    if date.fromisoformat(s.REFERENCE_MONDAY).weekday() != 0:
        raise SystemExit("REFERENCE_MONDAY doit être un lundi")
    source = spark.read.format(fmt).load(f"{bronze}/mendeley/traffic")
    ecrire(construire_silver(observations_mendeley(source), "mendeley_xlsx"),
           f"{silver}/traffic_batch", fmt)

if __name__ == "__main__":
    spark = get_spark("silver-batch")
    run(spark)
    print("silver/traffic_batch :", spark.read.format("delta").load(f"{s.SILVER}/traffic_batch").count(), "lignes")
    spark.stop()
