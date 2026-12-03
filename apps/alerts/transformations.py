from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from apps.alerts.schemas import ENRICHED_EVENT_SCHEMA


def deserialize_enriched_events(
    kafka_df: DataFrame,
) -> DataFrame:

    return (
        kafka_df
        .select(
            F.from_json(
                F.col("value").cast("string"),
                ENRICHED_EVENT_SCHEMA,
            ).alias("event")
        )
        .select("event.*")
    )


def detect_alerts(
    events_df: DataFrame,
    speed_threshold: int = 120,
    rpm_threshold: int = 6000,
) -> DataFrame:

    speed_condition = (
        F.col("speed") > speed_threshold
    )

    gear_condition = (
        F.col("expected_gear") != F.col("gear")
    )

    rpm_condition = (
        F.col("rpm") > rpm_threshold
    )

    return events_df.filter(
        speed_condition
        | gear_condition
        | rpm_condition
    )
