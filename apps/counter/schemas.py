from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType,
)


ALERT_EVENT_SCHEMA = StructType([
    StructField("event_id", StringType(), True),
    StructField("event_time", TimestampType(), True),
    StructField("car_id", IntegerType(), True),
    StructField("color_name", StringType(), True),
    StructField("speed", IntegerType(), True),
    StructField("gear", IntegerType(), True),
    StructField("rpm", IntegerType(), True),
])
