import os
from pathlib import Path

from dotenv import load_dotenv
from pyspark.sql import SparkSession

PROJECT_ROOT = Path(__file__).resolve().parents[2]
JARS_DIR = PROJECT_ROOT / "infrastructure/spark/jars"

load_dotenv(PROJECT_ROOT / ".env")


def create_spark_session(
    app_name: str,
    master: str | None = None,
) -> SparkSession:

    jars = [
        JARS_DIR / "hadoop-aws-3.3.4.jar",
        JARS_DIR / "aws-java-sdk-bundle-1.12.262.jar",
    ]

    for jar in jars:
        if not jar.is_file():
            raise FileNotFoundError(f"Missing JAR: {jar}")

    endpoint = os.getenv(
        "S3_ENDPOINT",
        "http://localhost:8333",
    )

    spark = (
        SparkSession.Builder()
        .appName(app_name)
        .master(master or os.getenv("SPARK_MASTER", "local[2]"))
        .config(
            "spark.jars",
            ",".join(str(jar) for jar in jars),
        )
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            endpoint,
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.environ["S3_ACCESS_KEY"],
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.environ["S3_SECRET_KEY"],
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true",
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            str(endpoint.startswith("https://")).lower(),
        )
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))

    return spark
