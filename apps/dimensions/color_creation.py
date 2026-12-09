"""
Car Color Dimension Creation
============================

Creates the reference dataset containing supported vehicle colors.

Responsibilities:
    - Define vehicle color identifiers and names.
    - Create a Spark DataFrame using an explicit schema.
    - Persist the car color dimension in object storage.

Output:
    s3a://spark/data/dims/car_colors

Output format:
    Parquet.

Execution mode:
    Batch.
"""

import os

from apps.common.spark_session import create_spark_session
from apps.common.storage import load_from_s3, save_to_s3


def main() -> None:
    spark = create_spark_session("ColorCreation")

    data = [
        (1, "Black"),
        (2, "Red"),
        (3, "Gray"),
        (4, "White"),
        (5, "Green"),
        (6, "Blue"),
        (7, "Pink"),
    ]

    schema = """
        color_id INT,
        color_name STRING
    """

    output_path = f"{os.environ['DIMENSIONS_PATH']}/car_colors"

    try:
        df = spark.createDataFrame(data, schema)

        save_to_s3(
            df=df,
            output_path=output_path,
            mode="overwrite",
        )

        stored_df = load_from_s3(spark, output_path)

        stored_df.orderBy("color_id").show()

        print(f"Records saved: {stored_df.count()}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
