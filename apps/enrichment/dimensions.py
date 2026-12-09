"""
Vehicle Dimension Lookup
========================

Provides reference data required for enriching incoming
vehicle telemetry events.

Responsibilities:
    - Load vehicle, model, and color dimensions.
    - Join dimension datasets using reference identifiers.
    - Build a unified vehicle lookup DataFrame.
    - Provide descriptive vehicle and driver attributes.

Inputs:
    s3a://spark/data/dims/cars
    s3a://spark/data/dims/car_models
    s3a://spark/data/dims/car_colors

Output attributes:
    - car_id
    - driver_id
    - brand_name
    - model_name
    - color_name

Implementation:
    Uses Spark DataFrame joins and broadcast optimization.
"""

import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from apps.common.storage import load_from_s3


def load_cars(spark: SparkSession) -> DataFrame:
    path = f"{os.environ['DIMENSIONS_PATH']}/cars"

    return load_from_s3(spark, path)


def load_models(spark: SparkSession) -> DataFrame:
    path = f"{os.environ['DIMENSIONS_PATH']}/car_models"

    return load_from_s3(spark, path)


def load_colors(spark: SparkSession) -> DataFrame:
    path = f"{os.environ['DIMENSIONS_PATH']}/car_colors"

    return load_from_s3(spark, path)


def build_car_lookup(
    cars_df: DataFrame,
    models_df: DataFrame,
    colors_df: DataFrame,
) -> DataFrame:

    return (
        cars_df.join(
            F.broadcast(models_df),
            on="model_id",
            how="left",
        )
        .join(
            F.broadcast(colors_df),
            on="color_id",
            how="left",
        )
        .select(
            F.col("car_id"),
            F.col("driver_id"),
            F.col("brand").alias("brand_name"),
            F.col("model").alias("model_name"),
            F.col("color_name"),
        )
    )


def load_car_lookup(spark: SparkSession) -> DataFrame:

    cars_df = load_cars(spark)
    models_df = load_models(spark)
    colors_df = load_colors(spark)

    return build_car_lookup(
        cars_df=cars_df,
        models_df=models_df,
        colors_df=colors_df,
    )
