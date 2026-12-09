"""
Spark Kafka Streaming Utilities
===============================

Provides reusable abstractions for integrating Spark Structured
Streaming with Apache Kafka.

Responsibilities:
    - Read streaming data from one or multiple Kafka topics.
    - Configure Kafka bootstrap servers and starting offsets.
    - Serialize DataFrame records into Kafka-compatible messages.
    - Write streaming DataFrames to Kafka topics.
    - Configure checkpoint locations and processing triggers.

Implementation:
    Uses the Spark Structured Streaming Kafka connector.
"""

import os
from typing import Literal

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQuery

StartingOffsets = Literal["earliest", "latest"]


def read_kafka_stream(
    spark: SparkSession,
    topic: str | list[str],
    starting_offsets: StartingOffsets = "latest",
    bootstrap_servers: str | None = None,
) -> DataFrame:

    servers = bootstrap_servers or os.environ["KAFKA_BOOTSTRAP_SERVERS"]

    topics = [topic] if isinstance(topic, str) else topic

    if not topics or any(not t.strip() for t in topics):
        raise ValueError("At least one valid Kafka topic is required")

    subscription = ",".join(t.strip() for t in topics)

    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("subscribe", subscription)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
        .load()
    )


def serialize_to_kafka(
    df: DataFrame,
    key_column: str,
) -> DataFrame:

    return df.select(
        F.col(key_column).cast("string").alias("key"),
        F.to_json(
            F.struct(*[F.col(name) for name in df.columns]),
            options={"ignoreNullFields": "false"},
        ).alias("value"),
    )


def write_kafka_stream(
    df: DataFrame,
    topic: str,
    checkpoint_path: str,
    query_name: str,
    trigger_seconds: int = 5,
    bootstrap_servers: str | None = None,
) -> StreamingQuery:

    servers = bootstrap_servers or os.environ["KAFKA_BOOTSTRAP_SERVERS"]

    return (
        df.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", servers)
        .option("topic", topic)
        .option("checkpointLocation", checkpoint_path)
        .outputMode("append")
        .queryName(query_name)
        .trigger(processingTime=f"{trigger_seconds} seconds")
        .start()
    )
