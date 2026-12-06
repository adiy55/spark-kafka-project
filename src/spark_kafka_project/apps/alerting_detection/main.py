from spark_kafka_project.apps.alerting_detection.alert_detection import AlertDetection
from spark_kafka_project.apps.alerting_detection.settings import Settings
from spark_kafka_project.core.spark_session_builder import build_spark_session


def main() -> None:
    settings = Settings()  # pyright: ignore[reportCallIssue]
    spark_session = build_spark_session("alerting-detection")

    try:
        AlertDetection(spark_session, settings).run()
    finally:
        spark_session.stop()


if __name__ == "__main__":
    main()
