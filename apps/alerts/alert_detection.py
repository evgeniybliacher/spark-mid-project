"""
AlertDetection Application
==========================

Continuously monitors enriched vehicle telemetry events
and identifies potentially abnormal driving conditions.

Processing flow:
    Kafka -> Deserialize -> Detect Alerts -> Kafka

Responsibilities:
    - Initialize a Kafka-enabled Spark session.
    - Consume enriched vehicle telemetry events.
    - Apply configurable alert detection rules.
    - Publish detected alert events to Kafka.
    - Manage streaming checkpoints and query lifecycle.

Input Kafka topic:
    samples-enriched

Output Kafka topic:
    alert-data

Checkpoint:
    runtime/checkpoints/alert-detection

Execution mode:
    Spark Structured Streaming.
"""

import logging
import os
from pathlib import Path
from typing import cast

from pyspark.sql.streaming import StreamingQuery

from apps.alerts.transformations import (
    deserialize_enriched_events,
    detect_alerts,
)
from apps.common.kafka_stream import (
    StartingOffsets,
    read_kafka_stream,
    serialize_to_kafka,
    write_kafka_stream,
)
from apps.common.spark_session import create_spark_session

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def main() -> None:

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )

    spark = create_spark_session(
        app_name="AlertDetection",
        enable_kafka=True,
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC",
    )

    query: StreamingQuery | None = None

    try:
        # 1. Load configuration

        input_topic = os.environ["KAFKA_ENRICHED_TOPIC"]
        output_topic = os.environ["KAFKA_ALERT_TOPIC"]

        checkpoint_path = str(PROJECT_ROOT / os.environ["ALERT_CHECKPOINT_PATH"])

        trigger_seconds = int(os.getenv("ALERT_TRIGGER_SECONDS", "5"))

        speed_threshold = int(os.getenv("ALERT_SPEED_THRESHOLD", "120"))

        rpm_threshold = int(os.getenv("ALERT_RPM_THRESHOLD", "6000"))

        offsets = os.getenv(
            "ALERT_STARTING_OFFSETS",
            "earliest",
        )

        if offsets not in ("earliest", "latest"):
            raise ValueError(f"Invalid starting offsets: {offsets}")

        # 2. Read Kafka stream

        kafka_df = read_kafka_stream(
            spark=spark,
            topic=input_topic,
            starting_offsets=cast(StartingOffsets, offsets),
        )

        # 3. Deserialize enriched events

        events_df = deserialize_enriched_events(kafka_df)

        # 4. Detect alerts

        alerts_df = detect_alerts(
            events_df=events_df,
            speed_threshold=speed_threshold,
            rpm_threshold=rpm_threshold,
        )

        # 5. Serialize alerts

        output_df = serialize_to_kafka(
            df=alerts_df,
            key_column="car_id",
        )

        # 6. Publish alerts to Kafka

        query = write_kafka_stream(
            df=output_df,
            topic=output_topic,
            checkpoint_path=checkpoint_path,
            query_name="AlertDetection",
            trigger_seconds=trigger_seconds,
        )

        logger.info("AlertDetection started")
        logger.info("Input topic: %s", input_topic)
        logger.info("Output topic: %s", output_topic)
        logger.info("Speed threshold: %s", speed_threshold)
        logger.info("RPM threshold: %s", rpm_threshold)
        logger.info("Checkpoint: %s", checkpoint_path)
        logger.info("Query ID: %s", query.id)

        # 7. Wait for termination

        query.awaitTermination()

    except KeyboardInterrupt:
        logger.info("Stopping AlertDetection")

    finally:
        if query is not None and query.isActive:
            query.stop()

        spark.stop()

        logger.info("AlertDetection stopped")


if __name__ == "__main__":
    main()
