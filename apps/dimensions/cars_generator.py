import os
import random

from apps.common.spark_session import create_spark_session
from apps.common.storage import load_from_s3, save_to_s3


def generate_cars(
    count: int = 20,
    seed: int = 42,
) -> list[tuple[int, int, int, int]]:

    rng = random.Random(seed)

    car_ids = rng.sample(
        range(1_000_000, 10_000_000),
        count,
    )

    return [
        (
            car_id,
            rng.randint(100_000_000, 999_999_999),
            rng.randint(1, 7),
            rng.randint(1, 7),
        )
        for car_id in car_ids
    ]


def main() -> None:
    spark = create_spark_session("CarsGenerator")

    schema = """
        car_id INT,
        driver_id INT,
        model_id INT,
        color_id INT
    """

    output_path = f"{os.environ['DIMENSIONS_PATH']}/cars"

    try:
        data = generate_cars(count=20)

        df = spark.createDataFrame(data, schema)

        save_to_s3(
            df=df,
            output_path=output_path,
            mode="overwrite",
        )

        stored_df = load_from_s3(spark, output_path)

        stored_df.show()

        print(f"Records saved: {stored_df.count()}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
