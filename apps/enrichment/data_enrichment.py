from errno import WSAEDQUOT

"""
DataEnrichment Application
==========================

Processes raw vehicle telemetry events and enriches them
with descriptive vehicle and driver information.

Processing flow:
    Kafka -> Deserialize -> Validate -> Enrich -> Kafka

Responsibilities:
    - Initialize a Kafka-enabled Spark session.
    - Load and cache vehicle reference data.
    - Consume raw telemetry events from Kafka.
    - Apply validation and enrichment transformations.
    - Calculate expected vehicle gear.
    - Publish enriched events to Kafka.
    - Manage streaming checkpoints and query lifecycle.

Input Kafka topic:
    sensors-sample

Output Kafka topic:
    samples-enriched

Checkpoint:
    runtime/checkpoints/data-enrichment

Execution mode:
    Spark Structured Streaming.
"""
import logging
import os
from pathlib import Path
from typing import cast

from pyspark.sql.streaming import StreamingQuery

from apps.common.kafka_stream import (
    StartingOffsets,
    read_kafka_stream,
    serialize_to_kafka,
    write_kafka_stream,
)
from apps.common.spark_session import create_spark_session
from apps.enrichment.dimensions import load_car_lookup
from apps.enrichment.transformations import (
    deserialize_sensor_events,
    enrich_sensor_events,
    validate_sensor_events,
)

logger = logging.getLogger(__name__)

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def main() -> None:

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )

    spark = create_spark_session(
        app_name="DataEnrichment",
        enable_kafka=True,
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC",
    )

    query: StreamingQuery | None = None
    car_lookup_df = None

    try:
        input_topic = os.environ["KAFKA_SENSORS_TOPIC"]

        output_topic = os.environ["KAFKA_ENRICHED_TOPIC"]

        checkpoint_path = str(PROJECT_ROOT / os.environ["ENRICHMENT_CHECKPOINT_PATH"])

        trigger_seconds = int(os.getenv("ENRICHMENT_TRIGGER_SECONDS", "5"))

        offsets = os.getenv(
            "ENRICHMENT_STARTING_OFFSETS",
            "earliest",
        )

        if offsets not in ("earliest", "latest"):
            raise ValueError(f"Invalid starting offsets: {offsets}")

        # 1. Load static dimensions

        logger.info("Loading car lookup")

        car_lookup_df = load_car_lookup(spark).cache()

        cars_count = car_lookup_df.count()

        if cars_count == 0:
            raise ValueError("Car lookup is empty")

        logger.info("Cars loaded: %s", cars_count)

        # 2. Read Kafka stream

        kafka_df = read_kafka_stream(
            spark=spark,
            topic=input_topic,
            starting_offsets=cast(StartingOffsets, offsets),
        )

        # 3. Deserialize events

        events_df = deserialize_sensor_events(kafka_df)

        # 4. Validate events

        valid_events_df = validate_sensor_events(events_df)

        # 5. Enrich events

        enriched_df = enrich_sensor_events(
            events_df=valid_events_df,
            car_lookup_df=car_lookup_df,
        )

        # 6. Serialize events

        output_df = serialize_to_kafka(
            df=enriched_df,
            key_column="car_id",
        )

        # 7. Start streaming

        query = write_kafka_stream(
            df=output_df,
            topic=output_topic,
            checkpoint_path=checkpoint_path,
            query_name="DataEnrichment",
            trigger_seconds=trigger_seconds,
        )

        logger.info("DataEnrichment started")
        logger.info("Input topic: %s", input_topic)
        logger.info("Output topic: %s", output_topic)
        logger.info("Checkpoint: %s", checkpoint_path)
        logger.info("Query ID: %s", query.id)

        # 8. Wait for termination

        query.awaitTermination()

    except KeyboardInterrupt:
        logger.info("Stopping DataEnrichment")

    finally:
        if query is not None and query.isActive:
            query.stop()

        if car_lookup_df is not None:
            car_lookup_df.unpersist()

        spark.stop()

        logger.info("DataEnrichment stopped")


if __name__ == "__main__":
    main()
