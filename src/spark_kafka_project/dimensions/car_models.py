from pyspark.sql import Row
from pyspark.sql import types as T

from spark_kafka_project.config import DIMENSIONS_S3_PATH
from spark_kafka_project.core.spark_session_builder import build_spark_session

spark = build_spark_session("car_models")

car_models_schema = (
    T.StructType()
    .add("model_id", T.IntegerType(), nullable=False)
    .add("car_brand", T.StringType(), nullable=False)
    .add("car_model", T.StringType(), nullable=False)
)

car_models_df = spark.createDataFrame(
    [
        Row(model_id=1, car_brand="Mazda", car_model="3"),
        Row(model_id=2, car_brand="Mazda", car_model="6"),
        Row(model_id=3, car_brand="Toyota", car_model="Corolla"),
        Row(model_id=4, car_brand="Hyundai", car_model="i20"),
        Row(model_id=5, car_brand="Kia", car_model="Sportage"),
        Row(model_id=6, car_brand="Kia", car_model="Rio"),
        Row(model_id=7, car_brand="Kia", car_model="Picanto"),
    ],
    schema=car_models_schema,
)

car_models_df.write.format("parquet").mode("overwrite").save(
    f"{DIMENSIONS_S3_PATH}/car_models"
)

spark.stop()
