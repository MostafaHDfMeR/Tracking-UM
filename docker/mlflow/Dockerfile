FROM python:3.11-slim
COPY wheels/ /tmp/wheels/
RUN pip install --no-cache-dir --no-index --find-links=/tmp/wheels \
    "numpy<2" "pandas<2.3" mlflow==2.12.1 "sqlalchemy<2.1" "setuptools<81" \
    && rm -rf /tmp/wheels
