import json
import time

import uuid7
from kafka import KafkaProducer
from pyspark.sql import DataFrame, Row, SparkSession

from spark_kafka_project.config import CARS_S3_PATH, KAFKA_SENSORS_SAMPLE_TOPIC
from spark_kafka_project.core.number_generator import RandomNumberGenerator

KAFKA_BROKER = "localhost:9092"


class DataGenerator:
    def __init__(self, spark_session: SparkSession):
        self._spark = spark_session
        self._speed_generator = RandomNumberGenerator(min=0, max=200)
        self._rpm_generator = RandomNumberGenerator(min=0, max=8000)
        self._gear_generator = RandomNumberGenerator(min=1, max=7)

    def execute(self):
        cars_df: DataFrame = self._spark.read.parquet(CARS_S3_PATH)
        cars_list: list[Row] = cars_df.collect()

        producer = KafkaProducer(
            bootstrap_servers=KAFKA_BROKER,
            value_serializer=lambda msg: json.dumps(msg).encode("utf-8"),
        )

        try:
            while True:
                for row in cars_list:
                    event_data = self._build_event_data(row)
                    producer.send(KAFKA_SENSORS_SAMPLE_TOPIC, value=event_data)
                producer.flush()
                time.sleep(1)  # sleep for 1 second
        finally:
            producer.close()

    def _build_event_data(self, car: Row) -> dict:
        uid_v7 = uuid7.create()
        timestamp = uuid7.time(uid_v7)  # extract creation datetime
        event_data = {
            "event_id": uid_v7,
            "event_time": timestamp,
            "car_id": car.car_id,
            "speed": next(self._speed_generator),
            "rpm": next(self._rpm_generator),
            "gear": next(self._gear_generator),
        }
        return event_data
