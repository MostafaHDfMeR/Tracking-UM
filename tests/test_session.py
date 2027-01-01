"""Réglages de la session Spark, sans démarrer Spark ni télécharger de JAR."""
import unittest
from unittest.mock import MagicMock, patch
from spark_jobs.common import spark_session

class Session(unittest.TestCase):
    def test_fuseau_et_acces_minio(self):
        vus = {}

        def capturer(builder, extra_packages=None):
            vus.update(builder._options)
            return MagicMock()

        with patch.object(spark_session, "configure_spark_with_delta_pip", capturer):
            spark_session.get_spark("test")
        self.assertEqual(vus["spark.sql.session.timeZone"], "UTC")
        self.assertEqual(vus["spark.driver.extraJavaOptions"], "-Duser.timezone=UTC")
        self.assertEqual(vus["spark.hadoop.fs.s3a.path.style.access"], "true")

if __name__ == "__main__":
    unittest.main()
