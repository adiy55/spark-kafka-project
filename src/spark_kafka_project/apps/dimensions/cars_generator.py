import random

from pyspark.sql import Row, SparkSession

from spark_kafka_project.apps.dimensions.settings import Settings
from spark_kafka_project.core.number_generator import (
    RandomDigitsGenerator,
    UniqueDigitsGenerator,
)
from spark_kafka_project.schemas.dimensions import CAR_SCHEMA


class CarsGenerator:
    def __init__(self, spark_session: SparkSession, settings: Settings):
        self._spark = spark_session
        self._settings = settings

        self._gen_7_uid = UniqueDigitsGenerator(digits=7)
        self._gen_9_id = RandomDigitsGenerator(digits=9)

    def run(self) -> None:
        self.generate_cars_batch(batch_size=20)

    def generate_cars_batch(self, batch_size: int) -> None:
        generated_cars = [self._generate_car() for _ in range(batch_size)]
        cars_df = self._spark.createDataFrame(
            generated_cars,
            schema=CAR_SCHEMA,
        )
        cars_df.write.format("parquet").mode("overwrite").save(
            self._settings.cars_s3_path
        )

    def _generate_car(self) -> Row:
        car_id = next(self._gen_7_uid)

        driver_id = next(self._gen_9_id)

        model_id = random.randint(1, 7)
        color_id = random.randint(1, 7)

        return Row(
            car_id=car_id, driver_id=driver_id, model_id=model_id, color_id=color_id
        )
