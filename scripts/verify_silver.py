"""Contrôles sur les tables Silver de la stack."""
from pyspark.sql import functions as F
from config import settings as s
from quality import silver_suite as q
from spark_jobs.common.spark_session import get_spark

METRIQUES = ["n_obs", "tti_mean", "tti_max", "travel_time_min_mean", "distance_km_mean", "speed_kmh_mean"]

spark = get_spark("silver-verify")
tables = {}
for nom in ("traffic_batch", "traffic_speed"):
    try:
        df = spark.read.format("delta").load(f"{s.SILVER}/{nom}")
    except Exception as exc:
        print(f"{nom}: NOT READABLE ({type(exc).__name__})")
        continue
    tables[nom] = df
    r = df.agg(F.count("*").alias("lignes"), F.sum("n_obs").alias("n_obs"),
               F.countDistinct("h3_index").alias("mailles"),
               F.countDistinct("window_start").alias("fenetres"),
               F.countDistinct("h3_index", "window_start").alias("cles")).first()
    colonnes_ok = df.columns == q.SILVER_COLUMNS
    print(f"{nom}: {r.asDict()} colonnes={'OK' if colonnes_ok else df.columns} "
          f"cle_unique={'OK' if r.cles == r.lignes else 'NON'}")

if len(tables) == 2:
    j = tables["traffic_batch"].alias("b").join(tables["traffic_speed"].alias("v"), ["h3_index", "window_start"])
    ecart = F.lit(False)
    for c in METRIQUES:
        ecart = ecart | (F.abs(F.col(f"b.{c}") - F.col(f"v.{c}")) > 1e-4)
    print(f"batch / speed : {j.count()} clés communes, {j.filter(ecart).count()} différentes (attendu 0)")
spark.stop()
