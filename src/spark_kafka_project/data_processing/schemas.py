from pyspark.sql import types as T

SENSORS_SAMPLE_SCHEMA = (
    T.StructType()
    .add("event_id", T.StringType(), nullable=False)
    .add("event_time", T.TimestampType(), nullable=False)
    .add("car_id", T.IntegerType(), nullable=False)
    .add("speed", T.IntegerType(), nullable=False)
    .add("rpm", T.IntegerType(), nullable=False)
    .add("gear", T.ShortType(), nullable=False)
)

SENSORS_SAMPLE_ENRICHED_SCHEMA = (
    T.StructType()
    .add("event_id", T.StringType(), nullable=False)
    .add("event_time", T.TimestampType(), nullable=False)
    .add("car_id", T.IntegerType(), nullable=False)
    .add("driver_id", T.IntegerType(), nullable=False)
    .add("brand_name", T.StringType(), nullable=False)
    .add("model_name", T.StringType(), nullable=False)
    .add("color_name", T.StringType(), nullable=False)
    .add("speed", T.IntegerType(), nullable=False)
    .add("rpm", T.IntegerType(), nullable=False)
    .add("gear", T.ShortType(), nullable=False)
    .add("expected_gear", T.IntegerType(), nullable=False)
)
