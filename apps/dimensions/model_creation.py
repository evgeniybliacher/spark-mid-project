import os

from apps.common.spark_session import create_spark_session
from apps.common.storage import load_from_s3, save_to_s3


def main() -> None:

    spark = create_spark_session("ModelCreation")

    data = [
        (1, "Mazda", "3"),
        (2, "Mazda", "6"),
        (3, "Toyota", "Corolla"),
        (4, "Hyundai", "i20"),
        (5, "Kia", "Sportage"),
        (6, "Kia", "Rio"),
        (7, "Kia", "Picanto"),
    ]

    schema = """
        model_id INT,
        brand STRING,
        model STRING
    """

    output_path = f"{os.environ['DIMENSIONS_PATH']}/car_models"

    try:
        df = spark.createDataFrame(data, schema)

        save_to_s3(
            df=df,
            output_path=output_path,
            mode="overwrite",
        )

        stored_df = load_from_s3(
            spark=spark,
            input_path=output_path,
        )

        stored_df.orderBy("model_id").show()

        print(f"Records saved: {stored_df.count()}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
