from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming.query import StreamingQuery

from spark_kafka_project.apps.sensor_enrichment.settings import Settings
from spark_kafka_project.schemas.dimensions import (
    CAR_COLORS_SCHEMA,
    CAR_MODELS_SCHEMA,
    CAR_SCHEMA,
)
from spark_kafka_project.schemas.sensors import (
    SENSORS_SAMPLE_ENRICHED_SCHEMA,
    SENSORS_SAMPLE_SCHEMA,
)


class DataEnrichment:
    def __init__(
        self,
        spark_session: SparkSession,
        settings: Settings,
    ) -> None:
        self._spark = spark_session
        self._settings = settings

    def run(self) -> None:
        parsed_sensor_samples_df = self._extract()
        enriched_df = self._transform(parsed_sensor_samples_df)
        query = self._load(enriched_df)
        try:
            query.awaitTermination()
        finally:
            query.stop()

    def _extract(self) -> DataFrame:
        stream_df = (
            self._spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self._settings.kafka_bootstrap_servers)
            .option("subscribe", self._settings.kafka_sensors_sample_topic)
            .option("startingOffsets", "earliest")
            .load()
            .select(F.col("value").cast(T.StringType()))
        )

        parsed_sensor_samples_df = stream_df.withColumn(
            "parsed_json", F.from_json(F.col("value"), SENSORS_SAMPLE_SCHEMA)
        ).select(F.col("parsed_json.*"))

        return parsed_sensor_samples_df

    def _transform(self, parsed_sensor_samples_df: DataFrame) -> DataFrame:
        cars_lookup_df = self._get_cars_joined().cache()
        cars_joined_df = F.broadcast(cars_lookup_df)

        # Spark rounds to the nearest whole number (2.5 -> 3). and the cast is to remove trailing .0
        enriched_sensors_sample_df: DataFrame = (
            parsed_sensor_samples_df.join(cars_joined_df, ["car_id"])
            .withColumn(
                "expected_gear",
                F.round(F.col("speed") / F.lit(30)).cast(T.IntegerType()),
            )
            .select(*SENSORS_SAMPLE_ENRICHED_SCHEMA.fieldNames())
        )

        return enriched_sensors_sample_df

    def _load(self, enriched_df: DataFrame) -> StreamingQuery:
        json_df: DataFrame = enriched_df.select(F.to_json(F.struct("*")).alias("value"))

        query: StreamingQuery = (
            json_df.writeStream.format("kafka")
            .option("kafka.bootstrap.servers", self._settings.kafka_bootstrap_servers)
            .option(
                "checkpointLocation",
                self._settings.data_enrichment_checkpoint_path,
            )
            .option("topic", self._settings.kafka_sensors_sample_enriched_topic)
            .outputMode("update")
            .start()
        )

        return query

    def _get_cars_joined(self) -> DataFrame:
        car_models_df = self._spark.read.schema(CAR_MODELS_SCHEMA).parquet(
            self._settings.car_models_path
        )
        car_colors_df = self._spark.read.schema(CAR_COLORS_SCHEMA).parquet(
            self._settings.car_colors_path
        )
        cars_df = self._spark.read.schema(CAR_SCHEMA).parquet(self._settings.cars_path)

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
