"""Features OSM par cellule H3 -> s3a://gold/osm_features, lu par gold_batch et gold_speed."""
from pyspark.errors import AnalysisException
from config import settings as s
from spark_jobs.common.osm_features import calculer_features_osm
from spark_jobs.common.spark_session import get_spark

def cellules_silver(spark, fmt, silver):
    cellules = set()
    for table in ("traffic_batch", "traffic_speed"):
        try:
            df = spark.read.format(fmt).load(f"{silver}/{table}")
        except AnalysisException:
            continue  # traffic_speed n'existe pas tant que le flux n'est pas rejoué
        cellules.update(r.h3_index for r in df.select("h3_index").distinct().collect())
    return sorted(cellules)

def run(spark, fmt="delta", silver=s.SILVER, gold=s.GOLD):
    cellules = cellules_silver(spark, fmt, silver)
    if not cellules:
        raise SystemExit("Aucune cellule H3 : construire Silver d'abord")
    features = spark.createDataFrame(calculer_features_osm(cellules))
    # dans Gold et pas dans data/ : le conteneur Airflow n'a pas le droit d'y écrire
    features.write.format(fmt).mode("overwrite").option("overwriteSchema", "true").save(f"{gold}/osm_features")
    return len(cellules)

if __name__ == "__main__":
    spark = get_spark("osm-features")
    try:
        print("gold/osm_features :", run(spark), "cellules")
    finally:
        spark.stop()
