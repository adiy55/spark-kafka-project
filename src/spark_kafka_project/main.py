from pyspark.sql import SparkSession

from spark_kafka_project.core.spark_session_builder import build_spark_session
from spark_kafka_project.data_processing.data_enrichment import DataEnrichment
from spark_kafka_project.data_processing.data_generator import DataGenerator
from spark_kafka_project.dimensions.cars_generator import CarsGenerator
from spark_kafka_project.dimensions.model_creation import ModelCreation
from spark_kafka_project.settings import KafkaSettings, StorageSettings


def run_dimensions(
    spark_session: SparkSession, storage_settings: StorageSettings
) -> None:
    model_creation = ModelCreation(spark_session, storage_settings)
    cars_generator = CarsGenerator(spark_session, storage_settings)

    model_creation.run()
    cars_generator.run()


def run_data_processing(
    spark_session: SparkSession,
    storage_settings: StorageSettings,
    kafka_settings: KafkaSettings,
) -> None:
    data_generator = DataGenerator(spark_session, storage_settings, kafka_settings)
    data_enrichment = DataEnrichment(spark_session, storage_settings, kafka_settings)

    try:
        data_enrichment.run()
        data_generator.run()
    finally:
        data_enrichment.cleanup()


def main() -> None:
    # Required settings are loaded from the environment or .env at runtime.
    storage_settings = StorageSettings()  # pyright: ignore[reportCallIssue]
    kafka_settings = KafkaSettings()  # pyright: ignore[reportCallIssue]

    spark_session = build_spark_session()

    try:
        run_dimensions(spark_session, storage_settings)
        run_data_processing(spark_session, storage_settings, kafka_settings)
    finally:
        spark_session.stop()


if __name__ == "__main__":
    main()
