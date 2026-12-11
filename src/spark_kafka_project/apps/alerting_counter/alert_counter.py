from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T
from pyspark.sql.streaming.query import StreamingQuery

from spark_kafka_project.apps.alerting_counter.settings import Settings
from spark_kafka_project.schemas.sensors import SENSORS_SAMPLE_ENRICHED_SCHEMA


class AlertCounter:
    def __init__(self, spark_session: SparkSession, settings: Settings) -> None:
        self._spark = spark_session
        self._settings = settings

    def run(self) -> None:
        extracted_df = self._extract()
        alert_count_df = self._transform(extracted_df)
        query = self._load(alert_count_df)

        try:
            query.awaitTermination()
        finally:
            query.stop()

    def _extract(self) -> DataFrame:
        stream_df = (
            self._spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", self._settings.kafka_bootstrap_servers)
            .option("subscribe", self._settings.kafka_alert_data_topic)
            .option("startingOffsets", "earliest")
            .load()
            .select(F.col("value").cast(T.StringType()))
        )

        parsed_anomalies_df = stream_df.withColumn(
            "parsed_json", F.from_json(F.col("value"), SENSORS_SAMPLE_ENRICHED_SCHEMA)
        ).select(F.col("parsed_json.*"))

        return parsed_anomalies_df

    def _transform(self, parsed_anomalies_df: DataFrame) -> DataFrame:
        color_name = F.col("color_name")
        alert_count_df = parsed_anomalies_df.agg(
            F.count("*").alias("num_of_rows"),
            F.count_if(color_name == "Black").alias("num_of_black"),
            F.count_if(color_name == "White").alias("num_of_white"),
            F.count_if(color_name == "Silver").alias("num_of_silver"),
            F.max(F.col("speed")).alias("maximum_speed"),
            F.max(F.col("gear")).alias("maximum_gear"),
            F.max(F.col("rpm")).alias("maximum_rpm"),
        )
        return alert_count_df

    def _load(self, alert_count_df: DataFrame) -> StreamingQuery:
        query = (
            alert_count_df.writeStream.format("console")
            .outputMode("update")  # todo: update vs complete?
            .options(truncate=False)
            .option(
                "checkpointLocation",
                self._settings.alert_counter_checkpoint_path,
            )
            .trigger(processingTime="15 minutes")
            .start()
        )
        return query
