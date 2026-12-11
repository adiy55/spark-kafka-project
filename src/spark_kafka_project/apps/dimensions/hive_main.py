from pyspark.sql import SparkSession

from spark_kafka_project.apps.dimensions.settings import Settings
from spark_kafka_project.core.spark_session_builder import build_spark_session
from spark_kafka_project.schemas.dimensions import (
    CAR_COLORS_SCHEMA,
    CAR_MODELS_SCHEMA,
    CAR_SCHEMA,
)


def register_dimensions(spark: SparkSession, settings: Settings) -> None:
    """Register external tables for the dimensions' Parquet files."""
    for table_name, path, schema in (
        ("default.car_models", settings.car_models_s3_path, CAR_MODELS_SCHEMA),
        ("default.car_colors", settings.car_colors_s3_path, CAR_COLORS_SCHEMA),
        ("default.cars", settings.cars_s3_path, CAR_SCHEMA),
    ):
        if not spark.catalog.tableExists(table_name):
            spark.catalog.createTable(
                table_name, path=path, source="parquet", schema=schema
            )


def main() -> None:
    settings = Settings()  # pyright: ignore[reportCallIssue]
    spark = build_spark_session("hive-dimensions")

    try:
        register_dimensions(spark, settings)
    finally:
        spark.stop()
