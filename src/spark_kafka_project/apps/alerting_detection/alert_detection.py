from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming.query import StreamingQuery

from spark_kafka_project.apps.alerting_detection.settings import Settings
from spark_kafka_project.schemas.sensors import SENSORS_SAMPLE_ENRICHED_SCHEMA


class AlertDetection:
    def __init__(self, spark_session: SparkSession, settings: Settings) -> None:
        self._spark = spark_session
        self._settings = settings

    def run(self) -> None:
        parsed_enriched_sensor_samples_df: DataFrame = self._extract()
        anomalies_df: DataFrame = self._transform(parsed_enriched_sensor_samples_df)
        query = self._load(anomalies_df)
        try:
            query.awaitTermination()
        finally:
            query.stop()

    def _extract(self) -> DataFrame:
        stream_df = (
            self._spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self._settings.kafka_bootstrap_servers)
            .option("subscribe", self._settings.kafka_sensors_sample_enriched_topic)
            .option("startingOffsets", "earliest")
            .load()
            .select(F.col("value").cast(T.StringType()))
        )

        parsed_enriched_sensor_samples_df = stream_df.withColumn(
            "parsed_json", F.from_json(F.col("value"), SENSORS_SAMPLE_ENRICHED_SCHEMA)
        ).select(F.col("parsed_json.*"))

        return parsed_enriched_sensor_samples_df

    def _transform(self, parsed_enriched_sensor_samples_df: DataFrame) -> DataFrame:
        anomalies_df = parsed_enriched_sensor_samples_df.where(
            (F.col("speed") > 120)
            | (F.col("gear") != F.col("expected_gear"))
            | (F.col("rpm") > 6000)
        )
        return anomalies_df

    def _load(self, anomalies_df: DataFrame) -> StreamingQuery:
        json_df: DataFrame = anomalies_df.select(
            F.to_json(F.struct("*")).alias("value")
        )

        query: StreamingQuery = (
            json_df.writeStream.format("kafka")
            .option("kafka.bootstrap.servers", self._settings.kafka_bootstrap_servers)
            .option(
                "checkpointLocation",
                self._settings.alert_data_checkpoint_path,
            )
            .option("topic", self._settings.kafka_alert_data_topic)
            .outputMode("update")
            .start()
        )

        return query
