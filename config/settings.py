"""Single source of configuration: everything comes from .env, with safe defaults."""
import os
from datetime import date, timedelta
from pathlib import Path
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"

# Charger .env uniquement si le processus a le droit de le lire.
# Dans Docker, les variables sont injectées par Compose.
if ENV_FILE.is_file() and os.access(ENV_FILE, os.R_OK):
    load_dotenv(ENV_FILE, override=False)

def env(name, default=None):
    value = os.getenv(name) or default
    if value is None:
        raise RuntimeError(f"Missing variable {name} in .env")
    return value

S3_ENDPOINT = env("S3_ENDPOINT", "http://localhost:9000")
S3_USER = env("MINIO_ROOT_USER")
S3_PASSWORD = env("MINIO_ROOT_PASSWORD")
BRONZE = env("BRONZE_PATH", "s3a://bronze")
SILVER = env("SILVER_PATH", "s3a://silver")
GOLD = env("GOLD_PATH", "s3a://gold")
MLFLOW_TRACKING_URI = env("MLFLOW_TRACKING_URI", "http://localhost:5000")

# PostgreSQL : base de restitution analytique
POSTGRES_HOST = env("POSTGRES_HOST", "localhost")
POSTGRES_PORT = env("POSTGRES_PORT", "5432")
POSTGRES_DB = env("POSTGRES_DB", "serving")
# exigés seulement par l'export et la publication (spark_jobs/common/postgres.py)
POSTGRES_USER = os.getenv("POSTGRES_USER")
POSTGRES_PASSWORD = os.getenv("POSTGRES_PASSWORD")
POSTGRES_SCHEMA = env("POSTGRES_SCHEMA", "analytics")

POSTGRES_JDBC_URL = (
    f"jdbc:postgresql://{POSTGRES_HOST}:{POSTGRES_PORT}/{POSTGRES_DB}"
)


KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = env("KAFKA_TOPIC", "traffic_events")
CONNECT_URL = env("CONNECT_URL", "http://localhost:8083")

SPARK_MASTER = env("SPARK_MASTER", "local[2]")
SPARK_DRIVER_MEMORY = env("SPARK_DRIVER_MEMORY", "2g")

H3_RESOLUTION = int(env("H3_RESOLUTION", "8"))
WINDOW_MINUTES = int(env("WINDOW_MINUTES", "60"))
REPLAY_SPEED = float(env("REPLAY_SPEED", "3600"))   # simulated seconds per real second
REFERENCE_MONDAY = env("REFERENCE_MONDAY", "2026-01-05")  # the dataset has no dates
# dimanche de la semaine : le modèle ne le voit jamais, il sert de test
TEST_START = (date.fromisoformat(REFERENCE_MONDAY) + timedelta(days=6)).isoformat()

# lon_min, lat_min, lon_max, lat_max
BBOX = tuple(float(v) for v in env("CASA_BBOX", "-7.75,33.45,-7.38,33.65").split(","))

MENDELEY_DIR = ROOT / "data/raw/mendeley"
MENDELEY_PARQUET = MENDELEY_DIR / "parquet"
OSM_DIR = ROOT / "data/raw/osm_casa"
