from pyspark.sql import SparkSession

from spark_kafka_project.apps.alerting_counter.alert_counter import AlertCounter
from spark_kafka_project.apps.alerting_counter.settings import Settings


def test_transform_counts_alerts_by_color_and_tracks_maxima(
    spark: SparkSession,
) -> None:
    counter = AlertCounter(
        spark,
        Settings(
            checkpoints_s3_path="s3a://test/checkpoints",
            kafka_bootstrap_servers="localhost:9092",
            kafka_alert_data_topic="test-alerts",
        ),
    )
    alerts = spark.createDataFrame(
        [
            ("Black", 140, 4, 5000),
            ("Black", 130, 5, 5100),
            ("White", 100, 6, 4000),
            ("Silver", 90, 3, 7000),
            ("Red", 80, 2, 6100),
        ],
        "color_name string, speed int, gear smallint, rpm int",
    )

    [summary] = counter._transform(alerts).collect()

    assert summary.asDict() == {
        "num_of_rows": 5,
        "num_of_black": 2,
        "num_of_white": 1,
        "num_of_silver": 1,
        "maximum_speed": 140,
        "maximum_gear": 6,
        "maximum_rpm": 7000,
    }
