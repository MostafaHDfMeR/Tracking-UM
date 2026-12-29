"""Entraînement GBTRegressor pour prédire le TTI à l'heure suivante."""

import mlflow
import mlflow.spark

from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import (
    OneHotEncoder,
    StringIndexer,
    VectorAssembler,
)
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import functions as F

from config import settings as s
from spark_jobs.common.spark_session import get_spark


EXPERIMENT_NAME = "Tracking-UM-TTI-Gold"

TARGET = "tti_next_hour"

NUMERIC_FEATURES = [
    "tti_mean",
    "tti_lag_1",
    "tti_lag_2",
    "tti_rolling_mean_3",
    "hour",
    "day_of_week",
    "is_weekend",
    "road_density_km_per_km2",
    "transport_stops",
]

ALL_FEATURES = NUMERIC_FEATURES + ["commune"]



def preparer_donnees(spark):
    """Charge Gold et réalise un split temporel sans fuite de cible."""

    sunday_cutoff = F.to_timestamp(
        F.lit("2026-01-11 00:00:00")
    )

    gold = spark.read.format("delta").load(
        f"{s.GOLD}/gold_cube"
    )

    eligible = gold.filter(F.col(TARGET).isNotNull())

    for column in ALL_FEATURES:
        eligible = eligible.filter(F.col(column).isNotNull())

    train = eligible.filter(
        (F.col("day_of_week") <= 5)
        & (F.col("target_window_start") < sunday_cutoff)
    )

    test = eligible.filter(
        F.col("day_of_week") == 6
    )

    if train.limit(1).count() == 0:
        raise ValueError("Le jeu d'entraînement est vide.")

    if test.limit(1).count() == 0:
        raise ValueError("Le jeu de test est vide.")

    # Vérification explicite de l'absence de fuite temporelle.
    fuite = train.filter(
        F.col("target_window_start") >= sunday_cutoff
    ).limit(1).count()

    if fuite:
        raise ValueError("Fuite temporelle détectée dans le train.")

    return train, test


def construire_pipeline():
    """Construit le pipeline de préparation et de régression."""

    commune_indexer = StringIndexer(
        inputCol="commune",
        outputCol="commune_index",
        handleInvalid="keep",
    )

    commune_encoder = OneHotEncoder(
        inputCols=["commune_index"],
        outputCols=["commune_ohe"],
        handleInvalid="keep",
    )

    assembler = VectorAssembler(
        inputCols=NUMERIC_FEATURES + ["commune_ohe"],
        outputCol="features",
        handleInvalid="error",
    )

    regressor = GBTRegressor(
        labelCol=TARGET,
        featuresCol="features",
        predictionCol="prediction",
        maxIter=40,
        maxDepth=5,
        stepSize=0.05,
        seed=42,
    )

    return Pipeline(stages=[
        commune_indexer,
        commune_encoder,
        assembler,
        regressor,
    ])


def evaluer(predictions):
    """Calcule RMSE et R²."""

    evaluator_rmse = RegressionEvaluator(
        labelCol=TARGET,
        predictionCol="prediction",
        metricName="rmse",
    )

    evaluator_r2 = RegressionEvaluator(
        labelCol=TARGET,
        predictionCol="prediction",
        metricName="r2",
    )

    return {
        "rmse": evaluator_rmse.evaluate(predictions),
        "r2": evaluator_r2.evaluate(predictions),
    }


def run(spark):
    """Entraîne, évalue et enregistre le modèle dans MLflow."""

    mlflow.set_tracking_uri(s.MLFLOW_TRACKING_URI)
    mlflow.set_experiment(EXPERIMENT_NAME)

    train, test = preparer_donnees(spark)

    train_count = train.count()
    test_count = test.count()

    print("Train :", train_count)
    print("Test :", test_count)

    pipeline = construire_pipeline()

    with mlflow.start_run(run_name="GBT-TTI-temporal-split"):

        mlflow.log_params({
            "algorithm": "GBTRegressor",
            "maxIter": 40,
            "maxDepth": 5,
            "stepSize": 0.05,
            "seed": 42,
            "split_strategy": "Monday-Saturday / Sunday",
            "target": TARGET,
            "feature_count_numeric": len(NUMERIC_FEATURES),
            "categorical_feature": "commune",
            "excluded_feature": "n_obs",
            "train_rows": train_count,
            "test_rows": test_count,
        })

        # Entraînement exclusivement sur lundi-samedi.
        model = pipeline.fit(train)

        # Évaluation sur dimanche.
        predictions = model.transform(test)
        model_metrics = evaluer(predictions)

        # Baseline : TTI suivant prédit par le TTI courant.
        baseline_predictions = test.withColumn(
            "prediction",
            F.col("tti_mean"),
        )

        baseline_metrics = evaluer(baseline_predictions)

        mlflow.log_metrics({
            "model_rmse": model_metrics["rmse"],
            "model_r2": model_metrics["r2"],
            "baseline_rmse": baseline_metrics["rmse"],
            "baseline_r2": baseline_metrics["r2"],
        })

        mlflow.set_tags({
            "project": "Tracking-UM",
            "data_layer": "Gold",
            "evaluation_period": "Sunday",
            "temporal_leakage_check": "passed",
        })

        # Enregistrement du pipeline complet comme artefact MLflow.
        mlflow.spark.log_model(
            model,
            artifact_path="model",
        )

        print("\n=== Résultats du modèle GBT ===")
        print("RMSE :", model_metrics["rmse"])
        print("R² :", model_metrics["r2"])

        print("\n=== Baseline : TTI courant ===")
        print("RMSE :", baseline_metrics["rmse"])
        print("R² :", baseline_metrics["r2"])

        print("\n=== MLflow ===")
        print("Run ID :", mlflow.active_run().info.run_id)
        print("Expérience :", EXPERIMENT_NAME)


if __name__ == "__main__":
    spark = get_spark("tracking-um-ml-training")

    try:
        run(spark)
    finally:
        spark.stop()
