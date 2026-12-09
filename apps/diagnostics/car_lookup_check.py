"""
Vehicle Lookup Diagnostics
==========================

Verifies the vehicle reference dataset used by the
DataEnrichment application.

Responsibilities:
    - Load vehicle reference dimensions.
    - Build the unified vehicle lookup DataFrame.
    - Inspect enriched vehicle reference attributes.

Purpose:
    Detect dimension data and lookup problems before
    starting telemetry enrichment.
"""

from pyspark.sql import functions as F

from apps.common.spark_session import create_spark_session
from apps.enrichment.dimensions import load_car_lookup


def main() -> None:

    spark = create_spark_session(
        app_name="CarLookupCheck",
    )

    try:
        lookup_df = load_car_lookup(spark)

        print("\n=== CAR LOOKUP SCHEMA ===")

        lookup_df.printSchema()

        print("\n=== CAR LOOKUP DATA ===")

        lookup_df.orderBy("car_id").show(
            20,
            truncate=False,
        )

        print("\n=== CAR LOOKUP STATISTICS ===")

        lookup_df.agg(
            F.count("*").alias("total_cars"),
            F.countDistinct("car_id").alias("unique_cars"),
            F.countDistinct("driver_id").alias("unique_drivers"),
            F.countDistinct("brand_name").alias("unique_brands"),
            F.countDistinct("color_name").alias("unique_colors"),
        ).show()

        print("\n=== DATA QUALITY ===")

        invalid_df = lookup_df.filter(
            F.col("driver_id").isNull()
            | F.col("brand_name").isNull()
            | F.col("model_name").isNull()
            | F.col("color_name").isNull()
        )

        invalid_count = invalid_df.count()

        print(f"Invalid cars: {invalid_count}")

        if invalid_count > 0:
            invalid_df.show(truncate=False)

            raise ValueError("Car lookup contains incomplete dimensions")

        print("\n=== EXECUTION PLAN ===")

        lookup_df.explain(mode="formatted")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
