"""
Alert Analytics Transformations
================================

Provides stateful Spark transformations for calculating
real-time vehicle alert statistics.

Responsibilities:
    - Deserialize alert events from multiple Kafka topics.
    - Validate incoming alert records.
    - Normalize vehicle color names.
    - Apply event-time watermarks.
    - Group events into sliding time windows.
    - Calculate analytical metrics.

Calculated metrics:
    - Total number of alert records.
    - Number of black vehicle alerts.
    - Number of white vehicle alerts.
    - Number of silver vehicle alerts.
    - Maximum recorded speed.
    - Maximum recorded gear.
    - Maximum recorded RPM.

Default window configuration:
    Window duration: 15 minutes.
    Slide duration: 1 minute.
    Watermark duration: 2 minutes.

Implementation:
    Uses stateful Spark Structured Streaming aggregations.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from apps.counter.schemas import ALERT_EVENT_SCHEMA


def deserialize_alert_events(
    kafka_df: DataFrame,
) -> DataFrame:

    return kafka_df.select(
        F.col("topic").alias("source_topic"),
        F.from_json(
            F.col("value").cast("string"),
            ALERT_EVENT_SCHEMA,
        ).alias("event"),
    ).select(
        "source_topic",
        "event.*",
    )


def validate_alert_events(
    events_df: DataFrame,
) -> DataFrame:

    return events_df.filter(
        F.col("event_id").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("car_id").isNotNull()
        & F.col("speed").between(0, 200)
        & F.col("gear").between(1, 7)
        & F.col("rpm").between(0, 8000)
    )


def aggregate_alerts(
    events_df: DataFrame,
    window_duration: str = "15 minutes",
    slide_duration: str = "1 minute",
    watermark_duration: str = "2 minutes",
) -> DataFrame:

    normalized_df = events_df.withColumn(
        "normalized_color",
        F.lower(F.trim(F.col("color_name"))),
    )

    watermarked_df = normalized_df.withWatermark(
        "event_time",
        watermark_duration,
    )

    return (
        watermarked_df.groupBy(
            F.window(
                F.col("event_time"),
                window_duration,
                slide_duration,
            )
        )
        .agg(
            F.count("*").alias("num_of_rows"),
            F.count(
                F.when(
                    F.col("normalized_color") == "black",
                    1,
                )
            ).alias("num_of_black"),
            F.count(
                F.when(
                    F.col("normalized_color") == "white",
                    1,
                )
            ).alias("num_of_white"),
            F.count(
                F.when(
                    F.col("normalized_color") == "silver",
                    1,
                )
            ).alias("num_of_silver"),
            F.max("speed").alias("maximum_speed"),
            F.max("gear").alias("maximum_gear"),
            F.max("rpm").alias("maximum_rpm"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "num_of_rows",
            "num_of_black",
            "num_of_white",
            "num_of_silver",
            "maximum_speed",
            "maximum_gear",
            "maximum_rpm",
        )
    )
