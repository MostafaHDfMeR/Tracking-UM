"""Connexion à la base de restitution, partagée par l'export et la publication."""
import psycopg2
from config import settings as s

def connexion():
    return psycopg2.connect(host=s.POSTGRES_HOST, port=s.POSTGRES_PORT, dbname=s.POSTGRES_DB,
                            user=s.env("POSTGRES_USER"), password=s.env("POSTGRES_PASSWORD"))

def creer_schema():
    # init.sql ne tourne que sur un volume Postgres vide, d'où ce rattrapage
    conn = connexion()
    try:
        with conn, conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {s.POSTGRES_SCHEMA}")
    finally:
        conn.close()
