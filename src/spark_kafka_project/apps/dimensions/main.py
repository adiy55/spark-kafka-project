from spark_kafka_project.apps.dimensions.cars_generator import CarsGenerator
from spark_kafka_project.apps.dimensions.model_creation import ModelCreation
from spark_kafka_project.apps.dimensions.settings import Settings
from spark_kafka_project.core.spark_session_builder import build_spark_session


def main() -> None:
    settings = Settings()  # pyright: ignore[reportCallIssue]
    spark_session = build_spark_session("dimensions")

    try:
        model_creation = ModelCreation(spark_session, settings)
        cars_generator = CarsGenerator(spark_session, settings)

        model_creation.run()
        cars_generator.run()
    finally:
        spark_session.stop()


if __name__ == "__main__":
    main()
