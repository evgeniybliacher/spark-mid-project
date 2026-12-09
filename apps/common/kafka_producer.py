"""
Kafka Producer Utilities
========================

Provides reusable Kafka producer functionality for publishing
messages to the telemetry event streaming platform.

Responsibilities:
    - Initialize and configure Kafka producers.
    - Publish messages with optional partition keys.
    - Process message delivery callbacks.
    - Flush pending messages before application shutdown.

Implementation:
    Uses the confluent-kafka Python client.
"""

import logging
import os

from confluent_kafka import KafkaError, Message, Producer
from dotenv import load_dotenv

load_dotenv()

logger = logging.getLogger(__name__)


def create_kafka_producer(
    client_id: str | None = None,
) -> Producer:

    config = {
        "bootstrap.servers": os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        "client.id": client_id
        or os.getenv(
            "KAFKA_CLIENT_ID",
            "python-producer",
        ),
        "acks": "all",
        "enable.idempotence": True,
        "linger.ms": int(os.getenv("KAFKA_LINGER_MS", "5")),
        "compression.type": os.getenv(
            "KAFKA_COMPRESSION_TYPE",
            "lz4",
        ),
    }

    return Producer(config)


def delivery_callback(
    error: KafkaError | None,
    message: Message,
) -> None:

    if error is not None:
        logger.error(
            "Message delivery failed: %s",
            error,
        )
        return

    logger.debug(
        "Delivered: topic=%s, partition=%s, offset=%s",
        message.topic(),
        message.partition(),
        message.offset(),
    )


def publish_message(
    producer: Producer,
    topic: str,
    value: str,
    key: str | None = None,
) -> None:

    producer.produce(
        topic=topic,
        key=key,
        value=value,
        on_delivery=delivery_callback,
    )

    producer.poll(0)


def flush_producer(
    producer: Producer,
    timeout: float = 10.0,
) -> None:

    remaining = producer.flush(timeout)

    if remaining > 0:
        raise TimeoutError(f"{remaining} Kafka messages remain undelivered")


def validate_topic(
    producer: Producer,
    topic: str,
    timeout: float = 5.0,
) -> None:

    metadata = producer.list_topics(timeout=timeout)

    topic_metadata = metadata.topics.get(topic)

    if topic_metadata is None:
        raise RuntimeError(f"Kafka topic '{topic}' does not exist")

    if topic_metadata.error is not None:
        raise RuntimeError(
            f"Kafka topic '{topic}' is unavailable: {topic_metadata.error}"
        )

    if not topic_metadata.partitions:
        raise RuntimeError(f"Kafka topic '{topic}' has no partitions")

    logger.info(
        "Kafka topic validated: %s, partitions=%s",
        topic,
        len(topic_metadata.partitions),
    )
