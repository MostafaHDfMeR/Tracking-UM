"""Prévision du TTI de la fenêtre suivante -> s3a://gold/predictions_tti."""
import mlflow
import mlflow.spark
from pyspark.ml.feature import StringIndexerModel, VectorAssembler
from pyspark.sql import functions as F

from config import settings as s
from spark_jobs.common.spark_session import get_spark

# dernière version enregistrée par notebooks/train_tti.ipynb
MODEL_URI = "models:/tracking-um-tti/latest"

def colonnes_du_modele(model):
    """Les colonnes attendues sont lues dans le pipeline, rien à recopier du notebook."""
    assembleur = next(e for e in model.stages if isinstance(e, VectorAssembler))
    indexeur = next(e for e in model.stages if isinstance(e, StringIndexerModel))
    return [c for c in assembleur.getInputCols() if c != "commune_ohe"] + [indexeur.getInputCol()]

def scorer(cube, model):
    """Une prévision par maille et par fenêtre, marquée selon ce que le modèle a vu."""
    complet = cube.dropna(subset=colonnes_du_modele(model))
    suivante = F.timestamp_seconds(F.unix_timestamp("window_start") + s.WINDOW_MINUTES * 60)
    limite = F.to_timestamp(F.lit(s.TEST_START))
    # mêmes règles que le notebook : seul 'test' mesure une erreur honnête
    jeu = (F.when(F.col("tti_next_hour").isNull(), "sans_reel")
           .when(F.col("day_of_week") == 6, "test")
           .when(F.col("target_window_start") < limite, "train")
           .otherwise("hors_train"))
    return model.transform(complet).select(
        "h3_index", "commune", "window_start",
        suivante.alias("target_window_start"),
        F.col("prediction").alias("tti_prevu"),
        F.col("tti_mean").alias("tti_actuel"),
        F.col("tti_next_hour").alias("tti_reel"),
        jeu.alias("jeu"),
    )

def run(spark, fmt="delta", gold=s.GOLD):
    mlflow.set_tracking_uri(s.MLFLOW_TRACKING_URI)
    model = mlflow.spark.load_model(MODEL_URI)
    predictions = scorer(spark.read.format(fmt).load(f"{gold}/gold_cube"), model)
    predictions.write.format(fmt).mode("overwrite").option("overwriteSchema", "true").save(f"{gold}/predictions_tti")
    return f"{gold}/predictions_tti"

if __name__ == "__main__":
    spark = get_spark("tracking-um-score")
    try:
        chemin = run(spark)
        spark.read.format("delta").load(chemin).groupBy("jeu").count().show()
    finally:
        spark.stop()
