import json
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer
from pyspark.sql import DataFrame, Row, SparkSession

from spark_kafka_project.apps.sensor_generator.settings import Settings
from spark_kafka_project.core.number_generator import RandomNumberGenerator
from spark_kafka_project.schemas.dimensions import CAR_SCHEMA


class DataGenerator:
    def __init__(
        self,
        spark_session: SparkSession,
        settings: Settings,
    ):
        self._spark = spark_session
        self._settings = settings

        self._speed_generator = RandomNumberGenerator(min=0, max=200)
        self._rpm_generator = RandomNumberGenerator(min=0, max=8000)
        self._gear_generator = RandomNumberGenerator(min=1, max=7)

    def run(self) -> None:
        cars_df: DataFrame = self._spark.read.schema(CAR_SCHEMA).parquet(
            self._settings.cars_path
        )
        cars_list: list[Row] = cars_df.collect()

        producer = KafkaProducer(
            bootstrap_servers=self._settings.kafka_bootstrap_servers,
            value_serializer=lambda msg: json.dumps(msg).encode("utf-8"),
        )

        try:
            while True:
                for row in cars_list:
                    event_data = self._build_event_data(row)
                    producer.send(
                        self._settings.kafka_sensors_sample_topic,
                        value=event_data,
                    )
                producer.flush()
                time.sleep(1)  # sleep for 1 second
        finally:
            producer.close()

    def _build_event_data(self, car: Row) -> dict:
        uid = uuid.uuid7()

        # fromtimestamp expects seconds, but uid.time is in milliseconds
        timestamp = datetime.fromtimestamp(uid.time / 1000, tz=timezone.utc).isoformat()

        event_data = {
            "event_id": str(uid),
            "event_time": timestamp,
            "car_id": car.car_id,
            "speed": next(self._speed_generator),
            "rpm": next(self._rpm_generator),
            "gear": next(self._gear_generator),
        }
        return event_data
