"""
AlertCounter Application
========================

Calculates real-time analytical statistics from vehicle
alert events using Spark Structured Streaming.

Processing flow:
    Kafka -> Deserialize -> Validate -> Aggregate -> Console

Responsibilities:
    - Initialize a Kafka-enabled Spark session.
    - Subscribe to multiple alert Kafka topics.
    - Validate and normalize incoming alert events.
    - Calculate event-time windowed aggregations.
    - Display analytical results in the console.
    - Manage streaming checkpoints and query lifecycle.

Input Kafka topics:
    - alert-data
    - anomaly-alerts

Output:
    Console streaming sink.

Default aggregation window:
    15 minutes.

Checkpoint:
    runtime/checkpoints/alert-counter

Execution mode:
    Stateful Spark Structured Streaming.
"""

import logging
import os
from pathlib import Path
from typing import cast

from pyspark.sql.streaming import StreamingQuery

from apps.common.console_stream import (
    OutputMode,
    write_console_stream,
)
from apps.common.kafka_stream import (
    StartingOffsets,
    read_kafka_stream,
)
from apps.common.spark_session import create_spark_session
from apps.counter.transformations import (
    aggregate_alerts,
    deserialize_alert_events,
    validate_alert_events,
)

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def main() -> None:

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )

    spark = create_spark_session(
        app_name="AlertCounter",
        enable_kafka=True,
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC",
    )

    query: StreamingQuery | None = None

    try:
        # 1. Load configuration

        input_topics = [
            os.environ["KAFKA_ALERT_TOPIC"],
            os.environ["KAFKA_ANOMALY_TOPIC"],
        ]

        checkpoint_path = str(PROJECT_ROOT / os.environ["COUNTER_CHECKPOINT_PATH"])

        trigger_seconds = int(os.getenv("COUNTER_TRIGGER_SECONDS", "10"))

        window_duration = os.getenv(
            "COUNTER_WINDOW_DURATION",
            "15 minutes",
        )

        slide_duration = os.getenv(
            "COUNTER_SLIDE_DURATION",
            "1 minute",
        )

        watermark_duration = os.getenv(
            "COUNTER_WATERMARK_DURATION",
            "2 minutes",
        )

        offsets = os.getenv(
            "COUNTER_STARTING_OFFSETS",
            "earliest",
        )

        output_mode = os.getenv(
            "COUNTER_OUTPUT_MODE",
            "update",
        )

        if offsets not in ("earliest", "latest"):
            raise ValueError(f"Invalid starting offsets: {offsets}")

        if output_mode not in ("append", "update", "complete"):
            raise ValueError(f"Invalid output mode: {output_mode}")

        # 2. Read both Kafka topics

        kafka_df = read_kafka_stream(
            spark=spark,
            topic=input_topics,
            starting_offsets=cast(
                StartingOffsets,
                offsets,
            ),
        )

        # 3. Deserialize JSON

        events_df = deserialize_alert_events(kafka_df)

        # 4. Validate events

        valid_events_df = validate_alert_events(events_df)

        # 5. Calculate window aggregations

        aggregated_df = aggregate_alerts(
            events_df=valid_events_df,
            window_duration=window_duration,
            slide_duration=slide_duration,
            watermark_duration=watermark_duration,
        )

        # 6. Write results to console

        query = write_console_stream(
            df=aggregated_df,
            checkpoint_path=checkpoint_path,
            query_name="AlertCounter",
            output_mode=cast(OutputMode, output_mode),
            trigger_seconds=trigger_seconds,
            num_rows=50,
            truncate=False,
        )

        logger.info("AlertCounter started")
        logger.info("Input topics: %s", input_topics)
        logger.info("Window duration: %s", window_duration)
        logger.info("Slide duration: %s", slide_duration)
        logger.info("Watermark: %s", watermark_duration)
        logger.info("Output mode: %s", output_mode)
        logger.info("Checkpoint: %s", checkpoint_path)
        logger.info("Query ID: %s", query.id)

        # 7. Wait for termination

        query.awaitTermination()

    except KeyboardInterrupt:
        logger.info("Stopping AlertCounter")

    finally:
        if query is not None and query.isActive:
            query.stop()

        spark.stop()

        logger.info("AlertCounter stopped")


if __name__ == "__main__":
    main()
