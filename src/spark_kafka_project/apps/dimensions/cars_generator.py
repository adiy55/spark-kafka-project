import random

from pyspark.sql import Row, SparkSession

from spark_kafka_project.apps.dimensions.settings import Settings
from spark_kafka_project.core.number_generator import (
    RandomDigitsGenerator,
    UniqueDigitsGenerator,
)
from spark_kafka_project.schemas.dimensions import CAR_SCHEMA


class CarsGenerator:
    def __init__(self, spark_session: SparkSession, settings: Settings) -> None:
        self._spark = spark_session
        self._settings = settings

    def run(self) -> None:
        self.generate_cars_batch(batch_size=20)

    def generate_cars_batch(self, batch_size: int) -> None:
        car_ids = UniqueDigitsGenerator(digits=7, max_ids=batch_size)
        driver_ids = RandomDigitsGenerator(digits=9)

        generated_cars = [
            self._generate_car(next(car_ids), next(driver_ids))
            for _ in range(batch_size)
        ]

        cars_df = self._spark.createDataFrame(
            generated_cars,
            schema=CAR_SCHEMA,
        )
        cars_df.write.format("parquet").mode("overwrite").save(
            self._settings.cars_s3_path
        )

    @staticmethod
    def _generate_car(car_id: int, driver_id: int) -> Row:
        model_id = random.randint(1, 7)
        color_id = random.randint(1, 7)

        return Row(
            car_id=car_id, driver_id=driver_id, model_id=model_id, color_id=color_id
        )
