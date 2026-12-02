from typing import Literal

from pyspark.sql import DataFrame, SparkSession

WriteMode = Literal[
    "overwrite",
    "append",
    "ignore",
    "errorifexists",
]


def save_to_s3(
    df: DataFrame,
    output_path: str,
    mode: WriteMode = "errorifexists",
    file_format: str = "parquet",
) -> None:

    if not output_path.startswith("s3a://"):
        raise ValueError(f"Invalid S3 output path: {output_path}")

    (df.write.format(file_format).mode(mode).save(output_path))


def load_from_s3(
    spark: SparkSession,
    input_path: str,
    file_format: str = "parquet",
) -> DataFrame:

    if not input_path.startswith("s3a://"):
        raise ValueError(f"Invalid S3 input path: {input_path}")

    return spark.read.format(file_format).load(input_path)
