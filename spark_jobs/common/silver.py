"""Bronze -> Silver : une seule logique pour le batch et le streaming."""
from pyspark.sql import functions as F
from pyspark.sql.types import StringType
from config import settings as s
from quality import silver_suite as q
from spark_jobs.common.cleaning import distance_km_col, travel_time_min_col

def observations_mendeley(bronze):
    """Bronze batch : pas de date dans la source, on reconstruit la semaine synthétique."""
    lundi = F.unix_timestamp(F.lit(s.REFERENCE_MONDAY), "yyyy-MM-dd")
    heure = lundi + F.col("day_index") * 86400 + F.col("hour") * 3600
    return bronze.select(
        "origin_point", "dest_point", F.timestamp_seconds(heure).alias("event_time"), "commune",
        "origin_lat", "origin_lon", "dest_lat", "dest_lon",
        F.col("distance_raw").alias("distance"), F.col("travel_time_raw").alias("temps"), "tti")

def observations_kafka(bronze):
    """Bronze Kafka : les messages illisibles restent en Bronze et ne montent pas."""
    return bronze.filter(F.col("event_id").isNotNull()).select(
        "origin_point", "dest_point", "event_time", "commune",
        "origin_lat", "origin_lon", "dest_lat", "dest_lon",
        F.col("distance_km").alias("distance"), F.col("travel_time_min").alias("temps"), "tti")

def preparer(obs):
    # Sans effet sur les valeurs déjà converties par le producteur
    obs = (obs.withColumn("distance_km", distance_km_col(F.col("distance")))
              .withColumn("travel_time_min", travel_time_min_col(F.col("temps")))
              .withColumn("speed_kmh", F.col("distance_km") / F.col("travel_time_min") * 60))
    # distinct() retire les rejeux : le producteur renvoie exactement les mêmes valeurs
    return obs.select(*q.OBS_COLUMNS).distinct()

def agreger(obs):
    """Une ligne par (h3_index, window_start). La maille est celle du point de départ."""
    res = s.H3_RESOLUTION

    def cellule(lat, lon):
        import h3
        return h3.geo_to_h3(lat, lon, res)

    largeur = s.WINDOW_MINUTES * 60
    obs = (obs.withColumn("h3_index", F.udf(cellule, StringType())("origin_lat", "origin_lon"))
              .withColumn("window_start", F.timestamp_seconds(
                  F.floor(F.unix_timestamp("event_time") / largeur) * largeur)))
    # Des sommes et pas des moyennes : une maille peut chevaucher deux communes
    par_commune = obs.groupBy("h3_index", "window_start", "commune").agg(
        F.count("*").alias("n"), F.sum("tti").alias("s_tti"), F.max("tti").alias("m_tti"),
        F.sum("travel_time_min").alias("s_temps"), F.sum("distance_km").alias("s_km"),
        F.sum("speed_kmh").alias("s_vitesse"))

    def moyenne(col):
        return F.round(F.sum(col) / F.sum("n"), 6)

    # À partir d'ici il n'y a plus ni numéro de point ni coordonnées (RGPD)
    return par_commune.groupBy("h3_index", "window_start").agg(
        F.max(F.struct("n", "commune")).getField("commune").alias("commune"),  # commune majoritaire
        F.sum("n").alias("n_obs"),
        moyenne("s_tti").alias("tti_mean"), F.max("m_tti").alias("tti_max"),
        moyenne("s_temps").alias("travel_time_min_mean"),
        moyenne("s_km").alias("distance_km_mean"),
        moyenne("s_vitesse").alias("speed_kmh_mean"))

def construire_silver(obs, source_system):
    propre = preparer(obs).persist()
    try:
        q.valider(propre, "silver_entree", q.entree())
        silver = (agreger(propre)
                  .withColumn("source_system", F.lit(source_system))
                  .withColumn("processed_at", F.current_timestamp())
                  .select(*q.SILVER_COLUMNS)).persist()
        q.valider(silver, "silver_sortie", q.sortie())
        return silver
    finally:
        propre.unpersist()

def ecrire(silver, chemin, fmt):
    silver.write.format(fmt).mode("overwrite").option("overwriteSchema", "true").save(chemin)
    silver.unpersist()
