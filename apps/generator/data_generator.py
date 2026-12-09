"""
DataGenerator Application
=========================

Simulates a fleet of vehicles continuously producing
real-time sensor measurements.

Responsibilities:
    - Load vehicle identifiers from the car dimension.
    - Generate telemetry events for every vehicle.
    - Serialize events into JSON messages.
    - Publish events to Apache Kafka.
    - Maintain a configurable generation interval.
    - Flush pending Kafka messages during shutdown.

Input:
    s3a://spark/data/dims/cars

Output Kafka topic:
    sensors-sample

Message format:
    JSON.

Default generation interval:
    One second.

Execution mode:
    Continuous.
"""

import logging
import os
import time

from apps.common.kafka_producer import (
    create_kafka_producer,
    flush_producer,
    publish_message,
    validate_topic,
)
from apps.common.spark_session import create_spark_session
from apps.common.storage import load_from_s3
from apps.generator.event_generator import generate_events

logger = logging.getLogger(__name__)


def load_car_ids() -> list[int]:

    spark = create_spark_session("DataGenerator")

    try:
        input_path = f"{os.environ['DIMENSIONS_PATH']}/cars"

        cars_df = load_from_s3(
            spark=spark,
            input_path=input_path,
        )

        return [
            int(row["car_id"]) for row in cars_df.select("car_id").distinct().collect()
        ]

    finally:
        spark.stop()


def main() -> None:

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )

    car_ids = load_car_ids()

    if not car_ids:
        raise ValueError("No cars found in S3")

    topic = os.environ["KAFKA_SENSORS_TOPIC"]

    interval = float(os.getenv("GENERATOR_INTERVAL_SECONDS", "1"))

    if interval <= 0:
        raise ValueError("Generator interval must be positive")

    producer = create_kafka_producer(
        client_id="DataGenerator",
    )

    validate_topic(producer, topic)

    total_events = 0

    logger.info("DataGenerator started")
    logger.info("Cars loaded: %s", len(car_ids))
    logger.info("Kafka topic: %s", topic)

    try:
        while True:
            events = generate_events(car_ids)

            for event in events:
                publish_message(
                    producer=producer,
                    topic=topic,
                    key=str(event.car_id),
                    value=event.to_json(),
                )

            total_events += len(events)

            logger.info(
                "Queued %s events. Total queued: %s",
                len(events),
                total_events,
            )

            time.sleep(interval)

    except KeyboardInterrupt:
        logger.info("Stopping DataGenerator")

    finally:
        flush_producer(producer)

        logger.info(
            "Total events queued: %s",
            total_events,
        )


if __name__ == "__main__":
    main()
