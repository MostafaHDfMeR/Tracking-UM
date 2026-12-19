"""Silver speed : suit la table Bronze Kafka -> s3a://silver/traffic_speed."""
import argparse
import time
from pyspark.errors import AnalysisException
from config import settings as s
from spark_jobs.common.silver import construire_silver, ecrire, observations_kafka
from spark_jobs.common.spark_session import get_spark

def recalculer(spark, fmt, bronze, silver):
    # On recalcule toute la table : à 74 000 messages c'est rapide, et les rejeux
    # ou les fenêtres reçues en deux morceaux se corrigent d'eux-mêmes
    obs = observations_kafka(spark.read.format(fmt).load(f"{bronze}/kafka/traffic_events"))
    if not obs.isEmpty():
        ecrire(construire_silver(obs, "kafka_replay"), f"{silver}/traffic_speed", fmt)

def attendre_table(spark, fmt, chemin, pause=5):
    # Un flux Delta échoue si la table n'existe pas : on attend le premier lot de stream_bronze
    while True:
        try:
            return spark.read.format(fmt).load(chemin).schema
        except AnalysisException:
            print("En attente de la table Bronze Kafka...", flush=True)
            time.sleep(pause)

def run(spark, once, fmt="delta", bronze=s.BRONZE, silver=s.SILVER):
    chemin = f"{bronze}/kafka/traffic_events"
    schema = attendre_table(spark, fmt, chemin)
    lecteur = spark.readStream.format(fmt)
    if fmt != "delta":  # les tests tournent en Parquet, qui exige un schéma
        lecteur = lecteur.schema(schema)

    def a_chaque_lot(lot, _):
        recalculer(lot.sparkSession, fmt, bronze, silver)

    writer = (lecteur.load(chemin).writeStream.foreachBatch(a_chaque_lot)
              .option("checkpointLocation", f"{silver}/_checkpoints/traffic_speed"))
    writer = writer.trigger(availableNow=True) if once else writer.trigger(processingTime="30 seconds")
    writer.start().awaitTermination()

if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="traite ce qui est là puis s'arrête")
    args = parser.parse_args()
    run(get_spark("silver-stream"), args.once)
