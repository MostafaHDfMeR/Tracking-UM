"""Run first. Standard library only, so it still works when the setup is broken."""
import importlib.util
import re
import socket
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
FILES = """config/__init__.py config/settings.py config/connectors/s3-sink-bronze.json
ingestion/__init__.py ingestion/mendeley.py ingestion/audit_raw.py ingestion/filter_osm.py
ingestion/convert_mendeley.py ingestion/load_bronze.py ingestion/producer.py ingestion/verify_bronze.py
spark_jobs/__init__.py spark_jobs/stream_bronze.py spark_jobs/common/__init__.py
spark_jobs/common/cleaning.py spark_jobs/common/spark_session.py scripts/smoke_s3a.py
scripts/integration_test.py tests/__init__.py tests/test_data.py tests/test_producer.py
tests/test_stream_transform.py docker/connect/Dockerfile docker-compose.yml .env""".split()
failed = False

def check(ok, label, fix="", level="FAIL"):
    global failed
    print(f"PASS  {label}" if ok else f"{level}  {label}  ->  {fix}")
    failed |= (not ok and level == "FAIL")

check(not str(ROOT).startswith("/mnt/"), "repo is on the Linux filesystem", "move it to ~/projets", "WARN")
check(sys.version_info[:2] == (3, 11), f"python {sys.version.split()[0]}", "source .venv/bin/activate")
try:
    java = subprocess.run(["java", "-version"], capture_output=True, text=True).stderr
    check('"17.' in java, "Java 17", "sudo apt-get install -y openjdk-17-jdk-headless", "WARN")
except FileNotFoundError:
    check(False, "Java installed", "sudo apt-get install -y openjdk-17-jdk-headless")
for module in "pyspark delta kafka openpyxl pandas pyarrow geopandas dotenv".split():
    check(importlib.util.find_spec(module) is not None, f"module {module}", "pip install -r requirements.txt")
missing = [f for f in FILES if not (ROOT / f).is_file()]
check(not missing, "project files present", f"missing: {' '.join(missing)}")

env_file = ROOT / ".env"
if env_file.is_file():
    env = dict(re.findall(r"^\s*([A-Z0-9_]+)=(.*?)\s*$", env_file.read_text(), re.M))
    check(bool(env.get("MINIO_ROOT_USER")), "MINIO_ROOT_USER set", "edit .env")
    check(len(env.get("MINIO_ROOT_PASSWORD", "")) >= 8, "MINIO_ROOT_PASSWORD >= 8 chars", "edit .env")
    check("-7.45" not in env.get("CASA_BBOX", ""), "CASA_BBOX not the old -7.45 value", "use -7.38")

books = list((ROOT / "data/raw/mendeley").glob("*.xlsx"))
check(len(books) == 1, f"one Mendeley workbook ({len(books)} found)", "put exactly one .xlsx in data/raw/mendeley")
for layer in ("roads", "transport", "railways"):
    check((ROOT / f"data/raw/osm_casa/{layer}.parquet").is_file(), f"OSM {layer}.parquet",
          "python -m ingestion.filter_osm", "WARN")
for name, port in (("MinIO", 9000), ("Kafka", 9092), ("Kafka Connect", 8083)):
    with socket.socket() as sock:
        sock.settimeout(1)
        check(sock.connect_ex(("localhost", port)) == 0, f"{name} port {port}",
              "docker compose --profile ingestion up -d", "WARN")
sys.exit(1 if failed else 0)
