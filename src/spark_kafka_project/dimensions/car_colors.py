from pyspark.sql import Row
from pyspark.sql import types as T

from spark_kafka_project.config import DIMENSIONS_S3_PATH
from spark_kafka_project.core.spark_session_builder import build_spark_session

spark = build_spark_session("car_colors")

car_colors_schema = (
    T.StructType()
    .add("color_id", T.IntegerType(), nullable=False)
    .add("color_name", T.StringType(), nullable=False)
)

car_colors_df = spark.createDataFrame(
    [
        Row(color_id=1, color_name="Black"),
        Row(color_id=2, color_name="Red"),
        Row(color_id=3, color_name="Gray"),
        Row(color_id=4, color_name="White"),
        Row(color_id=5, color_name="Green"),
        Row(color_id=6, color_name="Blue"),
        Row(color_id=7, color_name="Pink"),
    ],
    schema=car_colors_schema,
)

car_colors_df.write.format("parquet").mode("overwrite").save(
    f"{DIMENSIONS_S3_PATH}/car_colors"
)

spark.stop()
