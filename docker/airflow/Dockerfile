FROM apache/airflow:2.10.5-python3.11
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/*
USER airflow
# le lock sert de contraintes : mêmes versions que dans le venv
COPY requirements.txt requirements.lock.txt /tmp/
RUN python -m venv /opt/airflow/jobs-venv \
    && /opt/airflow/jobs-venv/bin/pip install --no-cache-dir -r /tmp/requirements.txt -c /tmp/requirements.lock.txt
