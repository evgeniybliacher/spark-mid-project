"""
Kafka Streaming Diagnostics
============================

Verifies Spark Structured Streaming connectivity
with Apache Kafka.

Purpose:
    Validate streaming source configuration and inspect
    incoming Kafka messages independently of the main
    telemetry processing applications.

Execution mode:
    Spark Structured Streaming.
"""

import os

from apps.common.kafka_stream import read_kafka_stream
from apps.common.spark_session import create_spark_session
from apps.enrichment.transformations import (
    deserialize_sensor_events,
    validate_sensor_events,
)


def main() -> None:

    spark = create_spark_session(
        app_name="KafkaStreamCheck",
        enable_kafka=True,
    )

    spark.conf.set(
        "spark.sql.session.timeZone",
        "UTC",
    )

    query = None

    try:
        kafka_df = read_kafka_stream(
            spark=spark,
            topic=os.environ["KAFKA_SENSORS_TOPIC"],
            starting_offsets="latest",
        )

        print("\n=== KAFKA SCHEMA ===")

        kafka_df.printSchema()

        events_df = deserialize_sensor_events(kafka_df)

        valid_events_df = validate_sensor_events(events_df)

        print("\n=== SENSOR EVENT SCHEMA ===")

        valid_events_df.printSchema()

        print(f"\nIs streaming: {valid_events_df.isStreaming}")

        query = (
            valid_events_df.writeStream.format("console")
            .outputMode("append")
            .option("truncate", "false")
            .option("numRows", 10)
            .trigger(processingTime="5 seconds")
            .start()
        )

        query.awaitTermination()

    except KeyboardInterrupt:
        print("\nStopping streaming diagnostic")

    finally:
        if query is not None and query.isActive:
            query.stop()

        spark.stop()


if __name__ == "__main__":
    main()
