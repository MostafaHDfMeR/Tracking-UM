FROM python:3.11-slim
# wheels/ est vide sur Git. Si pip coupe pendant le build (réseau instable), on télécharge
# les paquets sur l'hôte dans ce dossier et le build les prend sans aller sur PyPI.
COPY wheels/ /tmp/wheels/
# sqlalchemy 2.1 et setuptools 82 cassent le démarrage de MLflow 2.12.1
RUN if ls /tmp/wheels/*.whl >/dev/null 2>&1; then OPTS="--no-index --find-links=/tmp/wheels"; fi \
    && pip install --no-cache-dir $OPTS "numpy<2" "pandas<2.3" mlflow==2.12.1 "sqlalchemy<2.1" "setuptools<81" \
    && rm -rf /tmp/wheels
