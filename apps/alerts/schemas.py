from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
)

from apps.enrichment.schemas import SENSOR_EVENT_SCHEMA


ENRICHED_EVENT_SCHEMA = StructType([
    *SENSOR_EVENT_SCHEMA.fields,
    StructField("driver_id", IntegerType(), True),
    StructField("brand_name", StringType(), True),
    StructField("model_name", StringType(), True),
    StructField("color_name", StringType(), True),
    StructField("expected_gear", IntegerType(), False),
])
