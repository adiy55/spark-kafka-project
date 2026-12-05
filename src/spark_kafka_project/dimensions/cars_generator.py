import random

from pyspark.sql import Row, SparkSession

from spark_kafka_project.config import CARS_S3_PATH
from spark_kafka_project.core.number_generator import (
    RandomDigitsGenerator,
    UniqueDigitsGenerator,
)
from spark_kafka_project.dimensions.schemas import CAR_SCHEMA


class CarsGenerator:
    def __init__(self, spark_session: SparkSession):
        self._spark = spark_session
        self._gen_7_uid = UniqueDigitsGenerator(digits=7)
        self._gen_9_id = RandomDigitsGenerator(digits=9)

    def generate_cars_batch(self, batch_size: int = 20) -> None:
        generated_cars = [self._generate_car() for _ in range(batch_size)]
        cars_df = self._spark.createDataFrame(
            generated_cars,
            schema=CAR_SCHEMA,
        )
        cars_df.write.format("parquet").mode("overwrite").save(CARS_S3_PATH)

    def _generate_car(self) -> Row:
        car_id = next(self._gen_7_uid)

        driver_id = next(self._gen_9_id)

        model_id = random.randint(1, 7)
        color_id = random.randint(1, 7)

        return Row(
            car_id=car_id, driver_id=driver_id, model_id=model_id, color_id=color_id
        )
