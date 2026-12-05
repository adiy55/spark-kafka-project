from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming.query import StreamingQuery

from spark_kafka_project.data_processing.schemas import (
    SENSORS_SAMPLE_ENRICHED_SCHEMA,
    SENSORS_SAMPLE_SCHEMA,
)
from spark_kafka_project.settings import KafkaSettings, StorageSettings


class DataEnrichment:
    def __init__(
        self,
        spark_session: SparkSession,
        storage_settings: StorageSettings,
        kafka_settings: KafkaSettings,
    ) -> None:
        self._spark = spark_session
        self._storage_settings = storage_settings
        self._kafka_settings = kafka_settings
        self._cars_joined_df: DataFrame | None = None
        self._query: StreamingQuery | None = None

    def run(self) -> None:
        parsed_sensor_samples_df = self._extract()
        enriched_json_df = self._transform(parsed_sensor_samples_df)
        self._load(enriched_json_df)

    def cleanup(self) -> None:
        # check if None to avoid error (i.e. duplicate calls)
        if self._query is not None:
            self._query.stop()
            self._query = None

        if self._cars_joined_df is not None:
            self._cars_joined_df.unpersist()
            self._cars_joined_df = None

    def _extract(self) -> DataFrame:
        stream_df = (
            self._spark.readStream.format("kafka")
            .option(
                "kafka.bootstrap.servers", self._kafka_settings.kafka_bootstrap_servers
            )
            .option("subscribe", self._kafka_settings.kafka_sensors_sample_topic)
            .option("startingOffsets", "earliest")
            .load()
            .select(F.col("value").cast(T.StringType()))
        )

        parsed_sensor_samples_df = stream_df.withColumn(
            "parsed_json", F.from_json(F.col("value"), SENSORS_SAMPLE_SCHEMA)
        ).select(F.col("parsed_json.*"))

        return parsed_sensor_samples_df

    def _transform(self, parsed_sensor_samples_df) -> DataFrame:
        self._cars_joined_df = self._get_cars_joined().cache()

        # Spark rounds to the nearest whole number (2.5 -> 3). and the cast is to remove trailing .0
        enriched_sensors_sample_df = parsed_sensor_samples_df.join(
            self._cars_joined_df, ["car_id"]
        ).withColumn(
            "expected_gear",
            F.round(F.col("speed") / F.lit(30)).cast(T.IntegerType()),
        )

        target_cols = [
            F.col(col_name) for col_name in SENSORS_SAMPLE_ENRICHED_SCHEMA.fieldNames()
        ]

        # NOTE: the cols are selected here, no need to select in the df above
        enriched_json_df = enriched_sensors_sample_df.select(
            F.to_json(F.struct(target_cols)).alias("value")
        )

        return enriched_json_df

    def _load(self, json_df: DataFrame) -> None:
        self._query = (
            json_df.writeStream.format("kafka")
            .option(
                "kafka.bootstrap.servers", self._kafka_settings.kafka_bootstrap_servers
            )
            .option(
                "checkpointLocation",
                self._storage_settings.data_enrichment_checkpoint_s3_path,
            )
            .option("topic", self._kafka_settings.kafka_sensors_sample_enriched_topic)
            .outputMode("update")
            .start()
        )

    def _get_cars_joined(self):
        car_models_df = self._spark.read.parquet(
            self._storage_settings.car_models_s3_path
        )
        car_colors_df = self._spark.read.parquet(
            self._storage_settings.car_colors_s3_path
        )
        cars_df = self._spark.read.parquet(self._storage_settings.cars_s3_path)

        cars_joined = cars_df.join(car_models_df, ["model_id"]).join(
            car_colors_df, ["color_id"]
        )

        cars_enriched_df = cars_joined.select(
            F.col("car_id"),
            F.col("driver_id"),
            F.col("car_brand").alias("brand_name"),
            F.col("car_model").alias("model_name"),
            F.col("color_name"),
        )

        return cars_enriched_df
