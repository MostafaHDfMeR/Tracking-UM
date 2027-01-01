"""Publication vers Postgres, dans un schéma à part. Ignoré si Postgres n'est pas démarré."""
import unittest

from spark_jobs import publish_postgres
from spark_jobs.common.postgres import connexion

SCHEMA = "test_publication"


def postgres_disponible():
    try:
        connexion().close()
        return True
    except Exception:
        return False


@unittest.skipUnless(postgres_disponible(), "Postgres arrêté : docker compose --profile ml up -d")
class Publication(unittest.TestCase):
    def sql(self, requete):
        with self.conn, self.conn.cursor() as cur:
            cur.execute(requete)
            return cur.fetchall() if cur.description else None

    def setUp(self):
        self.conn = connexion()
        self.sql(f"DROP SCHEMA IF EXISTS {SCHEMA} CASCADE; CREATE SCHEMA {SCHEMA}")
        for table in publish_postgres.TABLES:
            self.sql(f"CREATE TABLE {SCHEMA}.{table}_staging (cle text, valeur int); "
                     f"INSERT INTO {SCHEMA}.{table}_staging VALUES ('a', 1)")

    def tearDown(self):
        self.sql(f"DROP SCHEMA {SCHEMA} CASCADE")
        self.conn.close()

    def test_publier_deux_fois_ne_duplique_pas(self):
        publish_postgres.run(SCHEMA)
        publish_postgres.run(SCHEMA)
        for table in publish_postgres.TABLES:
            self.assertEqual(self.sql(f"SELECT cle, valeur FROM {SCHEMA}.{table}"), [("a", 1)])

    def test_tout_ou_rien(self):
        publish_postgres.run(SCHEMA)
        premiere, derniere = publish_postgres.TABLES[0], publish_postgres.TABLES[-1]
        self.sql(f"UPDATE {SCHEMA}.{premiere}_staging SET valeur = 2; DROP TABLE {SCHEMA}.{derniere}_staging")
        with self.assertRaises(SystemExit):
            publish_postgres.run(SCHEMA)
        self.assertEqual(self.sql(f"SELECT valeur FROM {SCHEMA}.{premiere}"), [(1,)])

    def test_colonnes_dans_un_autre_ordre(self):
        table = publish_postgres.TABLES[0]
        self.sql(f"CREATE TABLE {SCHEMA}.{table} (valeur int, cle text)")
        publish_postgres.run(SCHEMA)
        self.assertEqual(self.sql(f"SELECT cle, valeur FROM {SCHEMA}.{table}"), [("a", 1)])


if __name__ == "__main__":
    unittest.main()
