FROM apache/superset:4.1.1
# l'image officielle n'installe pas le pilote PostgreSQL (seulement les images -dev)
USER root
RUN pip install --no-cache-dir psycopg2-binary==2.9.6
USER superset
