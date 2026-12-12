from datetime import UTC, datetime

import pytest
from pyspark.sql import Row, SparkSession

from spark_kafka_project.apps.sensor_enrichment.data_enrichment import DataEnrichment
from spark_kafka_project.apps.sensor_enrichment.settings import Settings
from spark_kafka_project.schemas.sensors import SENSORS_SAMPLE_SCHEMA


def test_transform_joins_car_details_and_rounds_expected_gear(
    spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    enrichment = DataEnrichment(
        spark,
        Settings(
            dimensions_s3_path="s3a://test/dimensions",
            checkpoints_s3_path="s3a://test/checkpoints",
            kafka_bootstrap_servers="localhost:9092",
            kafka_sensors_sample_topic="test-samples",
            kafka_sensors_sample_enriched_topic="test-enriched-samples",
        ),
    )
    cars = spark.createDataFrame(
        [(1, 42, "Mazda", "3", "Black")],
        "car_id int, driver_id int, brand_name string, model_name string, color_name string",
    )
    monkeypatch.setattr(enrichment, "_get_cars_joined", lambda: cars)
    timestamp = datetime(2026, 1, 1, tzinfo=UTC)
    samples = spark.createDataFrame(
        [
            ("known-car", timestamp, 1, 75, 2500, 2),
            ("unknown-car", timestamp, 2, 75, 2500, 2),
        ],
        schema=SENSORS_SAMPLE_SCHEMA,
    )

    rows = (
        enrichment._transform(samples)
        .select(
            "event_id",
            "driver_id",
            "brand_name",
            "model_name",
            "color_name",
            "expected_gear",
        )
        .collect()
    )

    assert rows == [
        Row(
            event_id="known-car",
            driver_id=42,
            brand_name="Mazda",
            model_name="3",
            color_name="Black",
            expected_gear=3,
        )
    ]
