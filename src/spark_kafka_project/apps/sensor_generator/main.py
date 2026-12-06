from spark_kafka_project.apps.sensor_generator.data_generator import DataGenerator
from spark_kafka_project.apps.sensor_generator.settings import Settings
from spark_kafka_project.core.spark_session_builder import build_spark_session


def main() -> None:
    settings = Settings()  # pyright: ignore[reportCallIssue]
    spark_session = build_spark_session("sensor-generator")

    try:
        data_generator = DataGenerator(spark_session, settings)

        # Runs until interrupted or an error occurs; finally releases resources.
        data_generator.run()
    finally:
        spark_session.stop()


if __name__ == "__main__":
    main()
