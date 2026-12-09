"""
Enriched Telemetry Event Schemas
================================

Defines Spark schemas for enriched vehicle telemetry events
consumed by the alert detection application.

Schemas:
    ENRICHED_EVENT_SCHEMA:
        Extends the original sensor event schema with
        vehicle reference attributes and expected gear.

Additional attributes:
    - driver_id
    - brand_name
    - model_name
    - color_name
    - expected_gear

Responsibilities:
    - Maintain the enriched event data contract.
    - Reuse existing sensor event schema definitions.
    - Support Kafka JSON deserialization.

Implementation:
    Uses PySpark StructType and StructField.
"""

from pyspark.sql.types import (
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from apps.enrichment.schemas import SENSOR_EVENT_SCHEMA

ENRICHED_EVENT_SCHEMA = StructType(
    [
        *SENSOR_EVENT_SCHEMA.fields,
        StructField("driver_id", IntegerType(), True),
        StructField("brand_name", StringType(), True),
        StructField("model_name", StringType(), True),
        StructField("color_name", StringType(), True),
        StructField("expected_gear", IntegerType(), False),
    ]
)
