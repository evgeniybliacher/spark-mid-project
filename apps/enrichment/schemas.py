"""
Sensor Event Schemas
====================

Defines Spark schemas for incoming vehicle telemetry events.

Schemas:
    SENSOR_EVENT_SCHEMA:
        Represents the structure of raw sensor events
        received from Apache Kafka.

Responsibilities:
    - Define expected telemetry fields.
    - Specify Spark data types and field nullability.
    - Provide a consistent schema for JSON deserialization.

Implementation:
    Uses PySpark StructType and StructField.
"""

from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

SENSOR_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_time", TimestampType(), False),
        StructField("car_id", IntegerType(), False),
        StructField("speed", IntegerType(), False),
        StructField("rpm", IntegerType(), False),
        StructField("gear", IntegerType(), False),
    ]
)
