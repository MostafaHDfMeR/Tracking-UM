"""Transformations communes Silver -> Gold : OSM et features temporelles."""

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from config import settings as s


OSM_COLUMNS = [
    "cell_area_km2",
    "road_length_m",
    "road_density_km_per_km2",
    "transport_stops",
    "road_primary_m",
    "road_secondary_m",
    "road_tertiary_m",
    "road_residential_m",
]


def enrichir_gold(silver, osm_features):
    """
    Enrichit Silver avec OSM et prépare les variables temporelles.

    La cible tti_next_hour correspond au TTI de l'heure suivante
    pour la même cellule H3. Elle est nulle si l'heure suivante
    n'est pas disponible.
    """

    # Une ligne OSM par cellule : jointure sans multiplication des lignes.
    gold = silver.join(
        osm_features.select("h3_index", *OSM_COLUMNS),
        on="h3_index",
        how="left",
    )

    # Fenêtre temporelle indépendante pour chaque cellule H3.
    w = Window.partitionBy("h3_index").orderBy("window_start")

    # Variables calendaires.
    gold = (
        gold
        .withColumn("hour", F.hour("window_start"))
        # Spark : dimanche=1, lundi=2... samedi=7.
        # Conversion : lundi=0 ... dimanche=6.
        .withColumn(
            "day_of_week",
            F.pmod(F.dayofweek("window_start") + F.lit(5), F.lit(7))
        )
        .withColumn(
            "is_weekend",
            F.when(F.col("day_of_week") >= 5, 1).otherwise(0)
        )
    )

    # Historique connu à l'heure courante.
    gold = (
        gold
        .withColumn("tti_lag_1", F.lag("tti_mean", 1).over(w))
        .withColumn("tti_lag_2", F.lag("tti_mean", 2).over(w))
        .withColumn(
            "tti_rolling_mean_3",
            F.avg("tti_mean").over(w.rowsBetween(-2, 0))
        )
    )

    # Cible : TTI de la fenêtre suivante, uniquement si elle vient
    # juste après (un trou dans la série laisse la cible vide).
    next_window = F.lead("window_start", 1).over(w)
    next_tti = F.lead("tti_mean", 1).over(w)

    gold = (
        gold
        .withColumn("target_window_start", next_window)
        .withColumn(
            "tti_next_hour",
            F.when(
                F.unix_timestamp(next_window)
                == F.unix_timestamp("window_start") + s.WINDOW_MINUTES * 60,
                next_tti
            )
        )
    )

    return gold
