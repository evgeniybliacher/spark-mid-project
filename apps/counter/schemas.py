"""
Alert Event Schemas
===================

Defines the common Spark schema used for processing alert
events from multiple Kafka topics.

Schemas:
    ALERT_EVENT_SCHEMA:
        Represents the subset of alert attributes required
        for real-time analytical aggregations.

Event attributes:
    - event_id
    - event_time
    - car_id
    - color_name
    - speed
    - gear
    - rpm

Responsibilities:
    - Provide a unified alert event data contract.
    - Support deserialization from multiple Kafka sources.
    - Define attributes required for analytical processing.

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

ALERT_EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("event_time", TimestampType(), True),
        StructField("car_id", IntegerType(), True),
        StructField("color_name", StringType(), True),
        StructField("speed", IntegerType(), True),
        StructField("gear", IntegerType(), True),
        StructField("rpm", IntegerType(), True),
    ]
)
