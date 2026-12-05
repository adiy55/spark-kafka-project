import random

from pyspark.sql import SparkSession

from spark_kafka_project.core.number_generator import (
    RandomNumberGenerator,
    UniqueNumberGenerator,
)
from spark_kafka_project.models.car import Car


class CarsGenerator:
    def __init__(self, spark_session: SparkSession):
        self._spark = spark_session
        self._gen_7_uid = UniqueNumberGenerator(digits=7)
        self._gen_9_id = RandomNumberGenerator(digits=9)

    def generate_cars_batch(self, batch_size: int = 20) -> list[Car]:
        return [self._generate_car() for _ in range(batch_size)]

    def _generate_car(self) -> Car:
        car_id = next(self._gen_7_uid)

        driver_id = next(self._gen_9_id)

        model_id = random.randint(1, 7)
        color_id = random.randint(1, 7)

        return Car(
            car_id=car_id, driver_id=driver_id, model_id=model_id, color_id=color_id
        )
