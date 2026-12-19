"""Single source of configuration: everything comes from .env, with safe defaults."""
import os
from pathlib import Path
from dotenv import load_dotenv

ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / ".env")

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

KAFKA_BOOTSTRAP = env("KAFKA_BOOTSTRAP", "localhost:9092")
KAFKA_TOPIC = env("KAFKA_TOPIC", "traffic_events")
CONNECT_URL = env("CONNECT_URL", "http://localhost:8083")

SPARK_MASTER = env("SPARK_MASTER", "local[2]")
SPARK_DRIVER_MEMORY = env("SPARK_DRIVER_MEMORY", "2g")

H3_RESOLUTION = int(env("H3_RESOLUTION", "8"))
WINDOW_MINUTES = int(env("WINDOW_MINUTES", "60"))
REPLAY_SPEED = float(env("REPLAY_SPEED", "3600"))   # simulated seconds per real second
REFERENCE_MONDAY = env("REFERENCE_MONDAY", "2026-01-05")  # the dataset has no dates

# lon_min, lat_min, lon_max, lat_max
BBOX = tuple(float(v) for v in env("CASA_BBOX", "-7.75,33.45,-7.38,33.65").split(","))

MENDELEY_DIR = ROOT / "data/raw/mendeley"
MENDELEY_PARQUET = MENDELEY_DIR / "parquet"
OSM_DIR = ROOT / "data/raw/osm_casa"
