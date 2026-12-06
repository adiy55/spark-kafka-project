from spark_kafka_project.apps.sensor_enrichment.data_enrichment import DataEnrichment
from spark_kafka_project.apps.sensor_enrichment.settings import Settings
from spark_kafka_project.core.spark_session_builder import build_spark_session


def main() -> None:
    settings = Settings()  # pyright: ignore[reportCallIssue]
    spark_session = build_spark_session("sensor-enrichment")

    try:
        DataEnrichment(spark_session, settings).run()
    finally:
        spark_session.stop()


if __name__ == "__main__":
    main()
