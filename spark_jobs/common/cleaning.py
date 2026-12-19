"""Règles d'unités du classeur Mendeley, partagées par le producteur et Silver."""

SEUIL_TEMPS = 1000     # au-delà, la décimale a sauté : 10283 veut dire 10,283 min
SEUIL_DISTANCE = 100   # au-delà, la valeur est en mètres (aucun trajet ne fait 100 km)

def travel_time_min(raw: float) -> float:
    return raw / 1000 if raw >= SEUIL_TEMPS else float(raw)

def distance_km(raw: float) -> float:
    return raw / 1000 if raw >= SEUIL_DISTANCE else float(raw)

# Les mêmes règles en colonnes Spark, pour éviter une UDF
def travel_time_min_col(col):
    from pyspark.sql import functions as F
    return F.when(col >= SEUIL_TEMPS, col / 1000).otherwise(col)

def distance_km_col(col):
    from pyspark.sql import functions as F
    return F.when(col >= SEUIL_DISTANCE, col / 1000).otherwise(col)
