"""
Spark Kafka Integration Diagnostics
===================================

Verifies integration between Apache Spark and Apache Kafka.

Purpose:
    Detect Kafka connectivity and Spark connector
    configuration problems before streaming execution.

Components:
    - Apache Spark.
    - Apache Kafka.
    - Spark SQL Kafka connector.
"""

import os

from apps.common.spark_session import create_spark_session


def main() -> None:

    spark = create_spark_session(
        app_name="KafkaSparkCheck",
        enable_kafka=True,
    )

    try:
        df = (
            spark.read.format("kafka")
            .option(
                "kafka.bootstrap.servers",
                os.environ["KAFKA_BOOTSTRAP_SERVERS"],
            )
            .option(
                "subscribe",
                os.environ["KAFKA_SENSORS_TOPIC"],
            )
            .option("startingOffsets", "earliest")
            .option("endingOffsets", "latest")
            .load()
        )

        df.printSchema()

        df.selectExpr(
            "CAST(key AS STRING) AS key",
            "CAST(value AS STRING) AS value",
            "topic",
            "partition",
            "offset",
            "timestamp",
        ).show(5, truncate=False)

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
