from datetime import UTC, datetime
from unittest.mock import Mock
from uuid import UUID

from pyspark.sql import Row, SparkSession

from spark_kafka_project.apps.sensor_generator.data_generator import DataGenerator
from spark_kafka_project.apps.sensor_generator.settings import Settings


def test_build_event_data_returns_valid_sensor_reading() -> None:
    generator = DataGenerator(
        Mock(spec=SparkSession),
        Settings(
            dimensions_s3_path="s3a://test/dimensions",
            kafka_bootstrap_servers="localhost:9092",
            kafka_sensors_sample_topic="test-samples",
        ),
    )

    event = generator._build_event_data(Row(car_id=42))

    assert event["car_id"] == 42
    assert UUID(event["event_id"]).version == 7
    assert datetime.fromisoformat(event["event_time"]).tzinfo == UTC
    assert 0 <= event["speed"] <= 200
    assert 0 <= event["rpm"] <= 8000
    assert 1 <= event["gear"] <= 7
