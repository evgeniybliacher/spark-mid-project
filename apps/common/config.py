import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parents[2]

load_dotenv(PROJECT_ROOT / ".env")


@dataclass(frozen=True)
class SparkConfig:
    master: str = os.getenv("SPARK_MASTER", "local[2]")
    log_level: str = os.getenv("SPARK_LOG_LEVEL", "WARN")
    shuffle_partitions: int = int(os.getenv("SPARK_SHUFFLE_PARTITIONS", "4"))


@dataclass(frozen=True)
class S3Config:
    endpoint: str = os.getenv("S3_ENDPOINT", "http://localhost:8333")
    access_key: str = os.getenv("S3_ACCESS_KEY", "")
    secret_key: str = os.getenv("S3_SECRET_KEY", "")
    bucket: str = os.getenv("S3_BUCKET", "spark")
    region: str = os.getenv("S3_REGION", "us-east-1")


@dataclass(frozen=True)
class DimensionsConfig:
    path: str = os.getenv("DIMENSIONS_PATH", "s3a://spark/data/dims")
    cars_count: int = int(os.getenv("CARS_COUNT", "20"))
    random_seed: int = int(os.getenv("RANDOM_SEED", "42"))


spark_config = SparkConfig()
s3_config = S3Config()
dimensions_config = DimensionsConfig()
