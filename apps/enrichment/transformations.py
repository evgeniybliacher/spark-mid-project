"""
Telemetry Enrichment Transformations
====================================

Provides Spark DataFrame transformations for processing
and enriching raw vehicle telemetry events.

Responsibilities:
    - Deserialize incoming Kafka JSON messages.
    - Validate required event attributes.
    - Validate vehicle sensor measurement ranges.
    - Enrich events with vehicle reference data.
    - Calculate the expected vehicle gear.
    - Select the enriched event output attributes.

Business rules:
    expected_gear = round(speed / 30)

Implementation:
    Uses Spark DataFrame API and built-in Spark SQL functions.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from apps.enrichment.schemas import SENSOR_EVENT_SCHEMA


def deserialize_sensor_events(
    kafka_df: DataFrame,
) -> DataFrame:

    return kafka_df.select(
        F.from_json(
            F.col("value").cast("string"),
            SENSOR_EVENT_SCHEMA,
        ).alias("event")
    ).select("event.*")


def validate_sensor_events(
    events_df: DataFrame,
) -> DataFrame:

    return events_df.filter(
        F.col("event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("car_id").between(1_000_000, 9_999_999)
        & F.col("speed").between(0, 200)
        & F.col("rpm").between(0, 8000)
        & F.col("gear").between(1, 7)
    )


def enrich_sensor_events(
    events_df: DataFrame,
    car_lookup_df: DataFrame,
) -> DataFrame:

    return (
        events_df.join(
            F.broadcast(car_lookup_df),
            on="car_id",
            how="left",
        )
        .withColumn(
            "expected_gear",
            F.round(F.col("speed") / 30).cast("int"),
        )
        .select(
            "event_id",
            "event_time",
            "car_id",
            "speed",
            "rpm",
            "gear",
            "driver_id",
            "brand_name",
            "model_name",
            "color_name",
            "expected_gear",
        )
    )
