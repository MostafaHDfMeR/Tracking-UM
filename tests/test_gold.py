"""Gold, découpage temporel, scoring et RGPD : Parquet et Spark local, sans Docker."""
import json
import os
import shutil
import sys
import tempfile
import unittest
from unittest.mock import patch

import h3
from pyspark.sql import SparkSession, functions as F

from config import settings as s
from ingestion.mendeley import find_workbook, read_traffic
from spark_jobs import build_osm_features, export_postgres, gold_batch, gold_cube, gold_speed, score_tti, silver_batch
from spark_jobs.common.gold import enrichir_gold

# aucun nom de colonne de Gold ou de la restitution ne doit contenir ça
INTERDIT = ("origin", "dest", "_lat", "_lon", "point", "event_id")


def charger_notebook():
    """Exécute les cellules « fonctions » du notebook, sans lancer d'entraînement."""
    nb = json.loads((s.ROOT / "notebooks/train_tti.ipynb").read_text(encoding="utf-8"))
    espace = {}
    for cellule in nb["cells"]:
        if "fonctions" in cellule["metadata"].get("tags", []):
            exec("".join(cellule["source"]), espace)
    return espace


class Gold(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
        cls.spark = (SparkSession.builder.master("local[2]")
                     .config("spark.sql.session.timeZone", "UTC")
                     .config("spark.sql.shuffle.partitions", "4").getOrCreate())
        cls.spark.sparkContext.setLogLevel("ERROR")
        cls.lac = tempfile.mkdtemp()
        bronze, cls.silver, cls.gold = (f"{cls.lac}/{n}" for n in ("bronze", "silver", "gold"))
        trajets = read_traffic(find_workbook(s.MENDELEY_DIR))
        cls.spark.createDataFrame(trajets).write.parquet(f"{bronze}/mendeley/traffic")
        silver_batch.run(cls.spark, "parquet", bronze, cls.silver)
        cls.spark.read.parquet(f"{cls.silver}/traffic_batch").write.parquet(f"{cls.silver}/traffic_speed")
        build_osm_features.run(cls.spark, "parquet", cls.silver, cls.gold)
        gold_batch.run(cls.spark, "parquet", cls.silver, cls.gold)
        gold_speed.run(cls.spark, "parquet", cls.silver, cls.gold)
        gold_cube.run(cls.spark, "parquet", cls.gold)
        cls.cube = cls.spark.read.parquet(f"{cls.gold}/gold_cube").cache()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()
        shutil.rmtree(cls.lac, ignore_errors=True)

    def une_maille(self):
        cellule = self.cube.select(F.min("h3_index")).first()[0]
        return self.cube.filter(F.col("h3_index") == cellule).orderBy("window_start").collect()

    def test_mailles_h3_resolution_8(self):
        cellules = [r.h3_index for r in self.cube.select("h3_index").distinct().collect()]
        self.assertTrue(cellules)
        self.assertEqual({h3.h3_get_resolution(c) for c in cellules}, {s.H3_RESOLUTION})
        self.assertEqual(self.cube.count(), self.cube.select("h3_index", "window_start").distinct().count())

    def test_rgpd_aucune_coordonnee_dans_gold(self):
        for table in ("gold_batch", "gold_cube", "cube_trafic", "osm_features"):
            colonnes = self.spark.read.parquet(f"{self.gold}/{table}").columns
            self.assertFalse([c for c in colonnes if any(m in c for m in INTERDIT)], table)

    def test_historique_sur_le_passe_cible_sur_la_suite(self):
        lignes = self.une_maille()
        for avant, ligne, apres in zip(lignes, lignes[1:], lignes[2:]):
            self.assertEqual(ligne.tti_lag_1, avant.tti_mean)
            self.assertEqual(ligne.tti_next_hour, apres.tti_mean)
        self.assertIsNone(lignes[0].tti_lag_1)
        self.assertIsNone(lignes[-1].tti_next_hour)

    def test_trou_dans_la_serie_laisse_la_cible_vide(self):
        cellule = self.une_maille()[0].h3_index
        silver = (self.spark.read.parquet(f"{self.silver}/traffic_batch")
                  .filter((F.col("h3_index") == cellule) & (F.hour("window_start") != 5)))
        osm = self.spark.read.parquet(f"{self.gold}/osm_features")
        heure_4 = (enrichir_gold(silver, osm).filter(F.hour("window_start") == 4)
                   .orderBy("window_start").first())
        self.assertIsNone(heure_4.tti_next_hour)

    def test_fenetre_de_30_minutes(self):
        cellule = self.une_maille()[0].h3_index
        silver = self.spark.read.parquet(f"{self.silver}/traffic_batch").filter(F.col("h3_index") == cellule)
        debut = F.unix_timestamp(F.lit(s.REFERENCE_MONDAY), "yyyy-MM-dd")
        silver = silver.withColumn(
            "window_start", F.timestamp_seconds(debut + (F.unix_timestamp("window_start") - debut) / 2))
        osm = self.spark.read.parquet(f"{self.gold}/osm_features")
        with patch.object(s, "WINDOW_MINUTES", 30):
            cibles = enrichir_gold(silver, osm).filter(F.col("tti_next_hour").isNotNull()).count()
        self.assertEqual(cibles, silver.count() - 1)

    def test_cube_priorite_au_batch_ligne_par_ligne(self):
        schema = "h3_index string, window_start int, tti_next_hour double"
        batch = self.spark.createDataFrame([("a", 1, None)], schema)
        speed = self.spark.createDataFrame([("a", 1, 9.0), ("b", 1, 7.0)], schema)
        cube = {r.h3_index: r for r in gold_cube.construire_cube(batch, speed).collect()}
        self.assertIsNone(cube["a"].tti_next_hour)
        self.assertEqual((cube["a"].gold_source, cube["b"].gold_source), ("batch", "speed"))
        self.assertEqual(cube["b"].tti_next_hour, 7.0)

    def test_cube_sql_total_general(self):
        total = (self.spark.read.parquet(f"{self.gold}/cube_trafic")
                 .filter("toutes_communes = 1 AND tous_jours = 1 AND toutes_heures = 1").collect())
        self.assertEqual(len(total), 1)
        self.assertEqual(total[0].n_obs, self.cube.agg(F.sum("n_obs")).first()[0])

    def test_split_temporel_puis_scoring(self):
        nb = charger_notebook()
        train, test = nb["preparer_donnees"](self.spark, "parquet", self.gold)
        # comparaison dans Spark : collect() rend les dates dans le fuseau du PC
        limite = F.to_timestamp(F.lit(s.TEST_START))
        self.assertEqual(train.filter(F.col("target_window_start") >= limite).count(), 0)
        self.assertEqual([r.day_of_week for r in test.select("day_of_week").distinct().collect()], [6])
        self.assertEqual(train.join(test, ["h3_index", "window_start"]).count(), 0)

        modele = nb["construire_pipeline"]().fit(train)
        previsions = score_tti.scorer(self.cube, modele)
        comptes = {r.jeu: r["count"] for r in previsions.groupBy("jeu").count().collect()}
        self.assertEqual(comptes["train"], train.count())
        self.assertEqual(comptes["test"], test.count())
        self.assertEqual(previsions.filter(F.col("tti_prevu").isNull()).count(), 0)
        self.assertFalse([c for c in previsions.columns if any(m in c for m in INTERDIT)])

    def test_geometries_de_la_maille_pas_des_points(self):
        geometries = export_postgres.construire_geometries(self.spark, self.cube).first()
        anneau = json.loads(geometries.h3_geojson)["coordinates"][0]
        attendu = [[lon, lat] for lon, lat in h3.h3_to_geo_boundary(geometries.h3_index, geo_json=True)]
        self.assertEqual(anneau, attendu)

    def test_moyennes_ponderees_par_n_obs(self):
        lignes = [("a", 1, 2.0, 2.0, 20.0, 1), ("b", 1, 4.0, 5.0, 40.0, 3)]
        cube = self.spark.createDataFrame(
            lignes, "h3_index string, window_start int, tti_mean double, tti_max double, speed_kmh_mean double, n_obs int")
        metrique = export_postgres.construire_realtime_metrics(cube).first()
        self.assertAlmostEqual(metrique.avg_tti, 3.5)
        self.assertAlmostEqual(metrique.avg_speed_kmh, 35.0)
        self.assertEqual(metrique.max_tti, 5.0)


if __name__ == "__main__":
    unittest.main()
