"""Silver : unités, H3, RGPD, contrats Great Expectations, batch = streaming. Parquet, sans Docker."""
import json
import os
import shutil
import sys
import tempfile
import threading
import time
import unittest
from datetime import datetime
import h3
from pyspark.sql import SparkSession, functions as F
from config import settings as s
from ingestion.mendeley import find_workbook, read_traffic
from ingestion.producer import to_event
from quality import silver_suite as q
from spark_jobs import silver_batch, silver_stream
from spark_jobs.common.cleaning import (distance_km, distance_km_col, travel_time_min,
                                        travel_time_min_col)
from spark_jobs.common.silver import construire_silver, observations_mendeley
from spark_jobs.stream_bronze import to_bronze

METRIQUES = ["n_obs", "tti_mean", "tti_max", "travel_time_min_mean", "distance_km_mean", "speed_kmh_mean"]

def par_cle(df):
    return {(r.h3_index, r.window_start): r for r in df.collect()}

class Silver(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        cls.spark = (SparkSession.builder.master("local[2]")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.lake = tempfile.mkdtemp()
        cls.bronze, cls.silver = f"{cls.lake}/bronze", f"{cls.lake}/silver"
        complet = read_traffic(find_workbook(s.MENDELEY_DIR))
        cls.deux_heures = complet[(complet.day_index == 0) & (complet.hour < 2)]  # 880 lignes
        cls.spark.createDataFrame(cls.deux_heures).write.parquet(f"{cls.bronze}/mendeley/traffic")

        # Bronze Kafka : les mêmes heures, envoyées deux fois, plus un message illisible
        lundi = datetime.fromisoformat(s.REFERENCE_MONDAY)
        msgs = [json.dumps(to_event(r, lundi)).encode() for r in cls.deux_heures.itertuples()]
        msgs = msgs + msgs + [b"pas du json"]
        rows = [(bytearray(v), "traffic_events", 0, i, datetime(2026, 1, 1)) for i, v in enumerate(msgs)]
        schema = "value binary, topic string, partition int, offset long, timestamp timestamp"
        to_bronze(cls.spark.createDataFrame(rows, schema)).write.parquet(f"{cls.bronze}/kafka/traffic_events")

        silver_batch.run(cls.spark, "parquet", cls.bronze, cls.silver)
        silver_stream.run(cls.spark, True, "parquet", cls.bronze, cls.silver)
        cls.batch = cls.spark.read.parquet(f"{cls.silver}/traffic_batch")
        cls.speed = cls.spark.read.parquet(f"{cls.silver}/traffic_speed")

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.lake, ignore_errors=True)

    def test_unites_identiques_en_python_et_en_spark(self):
        valeurs = [6.53, 99.9, 100.0, 999.0, 1000.0, 10283.0]
        out = (self.spark.createDataFrame([(v,) for v in valeurs], "v double")
               .select("v", travel_time_min_col(F.col("v")).alias("t"),
                       distance_km_col(F.col("v")).alias("d")).collect())
        for r in out:
            self.assertAlmostEqual(r.t, travel_time_min(r.v))
            self.assertAlmostEqual(r.d, distance_km(r.v))

    def test_aucun_identifiant_ni_coordonnee(self):
        for df in (self.batch, self.speed):
            self.assertEqual(df.columns, q.SILVER_COLUMNS)

    def test_maille_et_totaux(self):
        attendues = {(h3.geo_to_h3(a, b, s.H3_RESOLUTION), h)
                     for a, b, h in zip(self.deux_heures.origin_lat, self.deux_heures.origin_lon,
                                        self.deux_heures.hour)}
        self.assertEqual(self.batch.count(), len(attendues))
        self.assertEqual(self.batch.agg(F.sum("n_obs")).first()[0], 880)
        moyenne = self.batch.agg(F.sum(F.col("tti_mean") * F.col("n_obs")) / F.sum("n_obs")).first()[0]
        self.assertAlmostEqual(moyenne, self.deux_heures.tti.mean(), places=5)

    def test_streaming_egal_au_batch_malgre_les_rejeux(self):
        a, b = par_cle(self.batch), par_cle(self.speed)
        self.assertEqual(set(a), set(b))
        for cle in a:
            self.assertEqual(a[cle].commune, b[cle].commune)
            for m in METRIQUES:
                self.assertAlmostEqual(a[cle][m], b[cle][m], places=4)

    def test_silver_stream_attend_la_table_bronze(self):
        chemin = f"{self.lake}/attente/kafka/traffic_events"
        # la table apparaît 4 s après le démarrage, comme le premier lot de stream_bronze
        threading.Timer(4, lambda: self.spark.range(1).write.parquet(chemin)).start()
        debut = time.time()
        schema = silver_stream.attendre_table(self.spark, "parquet", chemin, pause=1)
        self.assertGreaterEqual(time.time() - debut, 3)
        self.assertEqual(schema.fieldNames(), ["id"])

    def _doit_refuser(self, modification, colonne):
        source = self.spark.read.parquet(f"{self.bronze}/mendeley/traffic")
        obs = modification(observations_mendeley(source))
        with self.assertRaises(q.QualiteError) as ctx:
            construire_silver(obs, "test")
        self.assertIn(colonne, str(ctx.exception))

    def _une_ligne(self, colonne, valeur):
        def modifier(obs):
            cible = (F.col("origin_point") == 0) & (F.col("dest_point") == 1)
            return obs.withColumn(colonne, F.when(cible, valeur).otherwise(F.col(colonne)))
        return modifier

    def test_point_hors_bbox(self):
        self._doit_refuser(self._une_ligne("origin_lon", F.lit(-8.5)), "origin_lon")

    def test_tti_aberrant(self):
        self._doit_refuser(self._une_ligne("tti", F.lit(50.0)), "tti")

    def test_commune_vide(self):
        self._doit_refuser(self._une_ligne("commune", F.lit(None).cast("string")), "commune")

    def test_unite_oubliee(self):
        # 900 passe sous le seuil de 1000 et donne une vitesse impossible
        self._doit_refuser(self._une_ligne("temps", F.lit(900.0)), "travel_time_min")

    def test_doublons_contradictoires(self):
        def doubler(obs):
            autre = obs.limit(1).withColumn("tti", F.col("tti") + 0.5)
            return obs.unionByName(autre)
        self._doit_refuser(doubler, "origin_point")

if __name__ == "__main__":
    unittest.main()
