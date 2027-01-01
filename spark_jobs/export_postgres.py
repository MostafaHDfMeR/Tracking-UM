"""Export contrôlé des données Gold vers PostgreSQL."""

import json

import h3
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config import settings as s
from spark_jobs.common.postgres import creer_schema
from spark_jobs.common.spark_session import get_spark


def construire_geometries(spark, gold):
    """Construit un GeoJSON Polygon pour chaque cellule H3."""

    cellules = [
        row["h3_index"]
        for row in gold.select("h3_index").distinct().collect()
    ]

    geometries = []

    for cell in cellules:
        boundary = h3.h3_to_geo_boundary(cell, geo_json=True)

        geojson = {
            "type": "Polygon",
            "coordinates": [
                [[float(lon), float(lat)] for lon, lat in boundary]
            ],
        }

        geometries.append((cell, json.dumps(geojson)))

    return spark.createDataFrame(
        geometries,
        ["h3_index", "h3_geojson"],
    )


def ecrire_staging(dataframe, table):
    """Écrit uniquement dans une table temporaire de staging."""

    if not table.endswith("_staging"):
        raise ValueError(f"Table non autorisée : {table}")

    (
        dataframe.write
        .format("jdbc")
        .option("url", s.POSTGRES_JDBC_URL)
        .option("dbtable", f"{s.POSTGRES_SCHEMA}.{table}")
        .option("user", s.env("POSTGRES_USER"))
        .option("password", s.env("POSTGRES_PASSWORD"))
        .option("driver", "org.postgresql.Driver")
        .option("batchsize", "1000")
        .mode("overwrite")
        .save()
    )

    print(f"Table staging écrite : {table}")


def moyenne_ponderee(colonne):
    # pondérée par n_obs : une ligne qui résume 10 trajets compte plus qu'une ligne d'un seul
    return F.sum(F.col(colonne) * F.col("n_obs")) / F.sum("n_obs")


def construire_top_zones(gold, geometries):
    """Classe les cellules selon leur TTI moyen."""

    zones = (
        gold
        .groupBy("h3_index", "commune")
        .agg(
            moyenne_ponderee("tti_mean").alias("avg_tti"),
            F.max("tti_max").alias("max_tti"),
            moyenne_ponderee("speed_kmh_mean").alias("avg_speed_kmh"),
            F.avg("road_density_km_per_km2").alias(
                "road_density_km_per_km2"
            ),
            F.max("transport_stops").alias("transport_stops"),
            F.count("*").alias("n_windows"),
        )
        .join(geometries, on="h3_index", how="left")
        .withColumn(
            "ranking",
            F.row_number().over(Window.orderBy(F.desc("avg_tti"), F.asc("h3_index")))
        )
        .filter(F.col("ranking") <= 10)
        .orderBy("ranking")
    )

    return zones


def construire_realtime_metrics(gold):
    """Agrège les indicateurs par fenêtre horaire."""

    return (
        gold
        .groupBy("window_start")
        .agg(
            F.countDistinct("h3_index").alias("cells_observed"),
            moyenne_ponderee("tti_mean").alias("avg_tti"),
            F.max("tti_max").alias("max_tti"),
            moyenne_ponderee("speed_kmh_mean").alias("avg_speed_kmh"),
            F.sum("n_obs").alias("total_observations"),
        )
        .withColumn(
            "data_period",
            F.lit("historical_synthetic_replay"),
        )
        .orderBy("window_start")
    )


def run(spark, fmt="delta", gold=s.GOLD):
    cube = spark.read.format(fmt).load(
        f"{gold}/gold_cube"
    )
    predictions = spark.read.format(fmt).load(f"{gold}/predictions_tti")  # score_tti
    agregats = spark.read.format(fmt).load(f"{gold}/cube_trafic")

    print("=== PRÉPARATION DES EXPORTS ===")
    print("Gold :", cube.count(), "lignes")

    geometries = construire_geometries(spark, cube)

    if geometries.count() != cube.select("h3_index").distinct().count():
        raise ValueError("Nombre de géométries H3 incohérent.")

    gold_serving = cube.join(
        geometries,
        on="h3_index",
        how="left",
    )

    top_zones = construire_top_zones(cube, geometries)
    realtime_metrics = construire_realtime_metrics(cube)

    exports = [
        (gold_serving, "gold_cube_serving_staging"),
        (top_zones, "top_zones_staging"),
        (realtime_metrics, "realtime_metrics_staging"),
        (predictions.join(geometries, on="h3_index", how="left"), "predictions_tti_staging"),
        (agregats, "cube_trafic_staging"),
    ]

    creer_schema()

    for dataframe, table in exports:
        print(f"\nPréparation : {table}")
        print("Nombre de lignes :", dataframe.count())
        ecrire_staging(dataframe, table)

    print("\n=== EXPORTS STAGING TERMINÉS ===")


if __name__ == "__main__":
    spark = get_spark("tracking-um-postgres-export")

    try:
        run(spark)
    finally:
        spark.stop()
