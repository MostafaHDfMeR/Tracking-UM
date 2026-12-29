"""Gold speed : Silver traffic_speed + OSM -> s3a://gold/gold_speed."""

from config import settings as s
from spark_jobs.common.gold import enrichir_gold
from spark_jobs.common.spark_session import get_spark


OSM_FEATURES_PATH = s.ROOT / "data/processed/gold/osm_features.parquet"


def run(spark, silver=s.SILVER, gold=s.GOLD):
    # 1. Lire les données Silver issues du flux vitesse.
    source = spark.read.format("delta").load(
        f"{silver}/traffic_speed"
    )

    # 2. Lire les caractéristiques spatiales OSM.
    osm_features = spark.read.parquet(str(OSM_FEATURES_PATH))

    # 3. Appliquer exactement les mêmes enrichissements que Gold batch.
    gold_df = enrichir_gold(source, osm_features)

    # 4. Écrire dans une table Delta indépendante.
    destination = f"{gold}/gold_speed"

    (
        gold_df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(destination)
    )

    return destination


if __name__ == "__main__":
    spark = get_spark("gold-speed")

    try:
        destination = run(spark)

        result = spark.read.format("delta").load(destination)

        print("Gold speed :", destination)
        print("Nombre de lignes :", result.count())
        print(
            "Clés distinctes :",
            result.select("h3_index", "window_start").distinct().count()
        )
    finally:
        spark.stop()
