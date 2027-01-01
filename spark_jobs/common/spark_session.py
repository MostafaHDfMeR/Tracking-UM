"""One Spark session for every job: Delta + MinIO (S3A) + Kafka."""
import os
import sys
from delta import configure_spark_with_delta_pip
from pyspark.sql import SparkSession
from config import settings as s

PACKAGES = [
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "com.amazonaws:aws-java-sdk-bundle:1.12.262",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1",
    "org.postgresql:postgresql:42.7.3",
]

def get_spark(app_name="tracking-um"):
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name).master(s.SPARK_MASTER)
        .config("spark.driver.memory", s.SPARK_DRIVER_MEMORY)
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.sql.session.timeZone", "UTC")
        # Le JDBC convertit les dates avec le fuseau de la JVM : sans ça, un export lancé
        # sur un PC à l'heure de Casablanca écrit tout avec +1 h dans Postgres
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.hadoop.fs.s3a.endpoint", s.S3_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", s.S3_USER)
        .config("spark.hadoop.fs.s3a.secret.key", s.S3_PASSWORD)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", str(s.S3_ENDPOINT.startswith("https")).lower())
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=PACKAGES).getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
