"""Gold cube : fusion Gold batch et Gold speed, avec priorité au batch."""

from pyspark.sql import functions as F

from config import settings as s
from spark_jobs.common.spark_session import get_spark


KEYS = ["h3_index", "window_start"]

# Cube analytique : toutes les combinaisons commune x jour x heure.
# Les colonnes tous_* valent 1 sur les lignes de total.
CUBE_SQL = """
SELECT commune, day_of_week, hour,
       SUM(n_obs) AS n_obs,
       SUM(tti_mean * n_obs) / SUM(n_obs) AS tti_mean,
       MAX(tti_max) AS tti_max,
       SUM(speed_kmh_mean * n_obs) / SUM(n_obs) AS speed_kmh_mean,
       CAST(GROUPING(commune) AS INT) AS toutes_communes,
       CAST(GROUPING(day_of_week) AS INT) AS tous_jours,
       CAST(GROUPING(hour) AS INT) AS toutes_heures
FROM gold_cube
GROUP BY CUBE(commune, day_of_week, hour)
"""


def construire_cube(batch, speed):
    """Fusionne les deux tables sans UNION ALL, batch prioritaire."""

    # Vérifier que les deux tables ont le même schéma.
    if batch.schema != speed.schema:
        raise ValueError("Les schémas gold_batch et gold_speed sont différents.")

    # Vérifier l'unicité des clés avant la jointure.
    for name, dataframe in [
        ("gold_batch", batch),
        ("gold_speed", speed),
    ]:
        duplicates = (
            dataframe
            .groupBy(*KEYS)
            .count()
            .filter(F.col("count") > 1)
            .limit(1)
            .count()
        )

        if duplicates:
            raise ValueError(f"Clés dupliquées détectées dans {name}.")

    b = batch.alias("b")
    sp = speed.alias("sp")

    # Jointure externe : conserve les lignes présentes dans l'une
    # ou l'autre des deux sources.
    joined = b.join(sp, on=KEYS, how="full_outer")

    # Les clés sont conservées même si elles sont absentes du batch.
    expressions = [
        F.coalesce(
            F.col(f"b.{column}"),
            F.col(f"sp.{column}")
        ).alias(column)
        for column in KEYS
    ]

    # Priorité ligne par ligne : une ligne présente en batch garde toutes ses
    # valeurs, même vides. Un coalesce colonne par colonne mélangeait les deux.
    du_batch = F.col("b.h3_index").isNotNull()
    expressions.extend(
        F.when(du_batch, F.col(f"b.{column}"))
        .otherwise(F.col(f"sp.{column}"))
        .alias(column)
        for column in batch.columns
        if column not in KEYS
    )

    # Identifier la source effectivement retenue.
    expressions.append(
        F.when(F.col("b.h3_index").isNotNull(), F.lit("batch"))
        .otherwise(F.lit("speed"))
        .alias("gold_source")
    )

    return joined.select(*expressions)


def cube_trafic(spark, cube):
    """Agrégations Spark SQL sur le cube Gold."""
    cube.createOrReplaceTempView("gold_cube")
    return spark.sql(CUBE_SQL)


def run(spark, fmt="delta", gold=s.GOLD):
    batch = spark.read.format(fmt).load(f"{gold}/gold_batch")
    speed = spark.read.format(fmt).load(f"{gold}/gold_speed")

    cube = construire_cube(batch, speed)

    destination = f"{gold}/gold_cube"

    (
        cube.write
        .format(fmt)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(destination)
    )

    (
        cube_trafic(spark, spark.read.format(fmt).load(destination))
        .write
        .format(fmt)
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(f"{gold}/cube_trafic")
    )

    return destination


if __name__ == "__main__":
    spark = get_spark("gold-cube")

    try:
        destination = run(spark)
        result = spark.read.format("delta").load(destination)

        print("Gold cube :", destination)
        print("Nombre de lignes :", result.count())
        print(
            "Clés distinctes :",
            result.select(*KEYS).distinct().count()
        )

        print("\nRépartition des sources :")
        result.groupBy("gold_source").count().show()

    finally:
        spark.stop()
