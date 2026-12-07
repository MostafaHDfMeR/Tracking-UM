# Tracking-UM
Plateforme Lambda sur Lakehouse Delta (MinIO), prévision de congestion à Casablanca, médaillon Bronze/Silver/Gold.

## Versions figées
Python 3.11, PySpark 3.5.1, delta-spark 3.1.0, h3 3.7.7 (API v3 : h3.geo_to_h3, h3.h3_to_geo_boundary, h3.polyfill), versions de requirements.txt pour le reste.

## Règles
- Chemins MinIO : s3a://bronze|silver|gold/... Endpoint lu dans S3_ENDPOINT, path-style access, identifiants dans MINIO_ROOT_USER et MINIO_ROOT_PASSWORD.
- Aucun secret ni adresse en dur : tout vient des variables d'environnement (.env chargé avec python-dotenv).
- Constantes (H3_RESOLUTION, WINDOW_MINUTES, bbox Casablanca) dans config/settings.py.
- Spark : SPARK_MASTER et SPARK_DRIVER_MEMORY viennent de l'environnement.
- Le nettoyage et l'indexation H3 vivent dans spark_jobs/common/, importés par les jobs batch et streaming.
- Batch et Speed écrivent dans des tables Delta séparées (gold_batch, gold_speed), vue gold_cube pour l'union.
- Aucune donnée nominative ni identifiant individuel en Silver et Gold.
