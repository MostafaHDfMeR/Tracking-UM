"""Gold cube : fusion Gold batch et Gold speed, avec priorité au batch."""

from pyspark.sql import functions as F

from config import settings as s
from spark_jobs.common.spark_session import get_spark


KEYS = ["h3_index", "window_start"]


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

    # Pour toutes les autres colonnes, batch est prioritaire.
    expressions.extend(
        F.coalesce(
            F.col(f"b.{column}"),
            F.col(f"sp.{column}")
        ).alias(column)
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


def run(spark, gold=s.GOLD):
    batch = spark.read.format("delta").load(f"{gold}/gold_batch")
    speed = spark.read.format("delta").load(f"{gold}/gold_speed")

    cube = construire_cube(batch, speed)

    destination = f"{gold}/gold_cube"

    (
        cube.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(destination)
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
