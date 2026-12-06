from spark_kafka_project.apps.alerting_counter.alert_counter import AlertCounter
from spark_kafka_project.apps.alerting_counter.settings import Settings
from spark_kafka_project.core.spark_session_builder import build_spark_session


def main() -> None:
    settings = Settings()  # pyright: ignore[reportCallIssue]
    spark_session = build_spark_session("alerting-counter")

    try:
        AlertCounter(spark_session, settings).run()
    finally:
        spark_session.stop()


if __name__ == "__main__":
    main()
