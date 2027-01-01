"""Publie les tables *_staging vers les tables lues par Superset et Grafana."""
from config import settings as s
from spark_jobs.common.postgres import connexion

TABLES = ["gold_cube_serving", "top_zones", "realtime_metrics", "predictions_tti", "cube_trafic"]

def publier(cur, table, schema):
    staging = f"{table}_staging"
    cur.execute("SELECT column_name FROM information_schema.columns "
                "WHERE table_schema = %s AND table_name = %s ORDER BY ordinal_position", (schema, staging))
    colonnes = ", ".join(f'"{c}"' for (c,) in cur.fetchall())
    if not colonnes:
        raise SystemExit(f"{schema}.{staging} absente : lancer l'export d'abord")
    cur.execute(f"CREATE TABLE IF NOT EXISTS {schema}.{table} (LIKE {schema}.{staging})")
    # TRUNCATE puis INSERT : la table garde ses droits et ses vues. Les colonnes sont
    # nommées pour ne jamais décaler les valeurs si leur ordre change.
    cur.execute(f"TRUNCATE {schema}.{table}")
    cur.execute(f"INSERT INTO {schema}.{table} ({colonnes}) SELECT {colonnes} FROM {schema}.{staging}")
    return cur.rowcount

def run(schema=s.POSTGRES_SCHEMA):
    conn = connexion()
    try:
        with conn, conn.cursor() as cur:  # une seule transaction : tout passe ou rien ne change
            for table in TABLES:
                print(f"{table} : {publier(cur, table, schema)} lignes")
    finally:
        conn.close()

if __name__ == "__main__":
    run()
