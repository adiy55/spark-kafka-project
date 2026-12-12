from pyspark.sql import SparkSession

from spark_kafka_project.apps.alerting_detection.alert_detection import AlertDetection
from spark_kafka_project.apps.alerting_detection.settings import Settings


def test_transform_keeps_only_anomalous_samples(spark: SparkSession) -> None:
    detector = AlertDetection(
        spark,
        Settings(
            checkpoints_s3_path="s3a://test/checkpoints",
            kafka_bootstrap_servers="localhost:9092",
            kafka_sensors_sample_enriched_topic="test-enriched-samples",
            kafka_alert_data_topic="test-alerts",
        ),
    )

    samples = spark.createDataFrame(
        [
            ("normal", 100, 5000, 4, 4),
            ("at-limits", 120, 6000, 4, 4),
            ("high-speed", 121, 5000, 4, 4),
            ("wrong-gear", 100, 5000, 3, 4),
            ("high-rpm", 100, 6001, 4, 4),
        ],
        "event_id string, speed int, rpm int, gear smallint, expected_gear int",
    )

    alerts = detector._transform(samples).collect()

    assert sorted(row.event_id for row in alerts) == [
        "high-rpm",
        "high-speed",
        "wrong-gear",
    ]
