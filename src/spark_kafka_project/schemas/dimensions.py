from pyspark.sql import types as T

CAR_MODELS_SCHEMA = (
    T.StructType()
    .add("model_id", T.IntegerType(), nullable=False)
    .add("car_brand", T.StringType(), nullable=False)
    .add("car_model", T.StringType(), nullable=False)
)

CAR_COLORS_SCHEMA = (
    T.StructType()
    .add("color_id", T.IntegerType(), nullable=False)
    .add("color_name", T.StringType(), nullable=False)
)

CAR_SCHEMA = (
    T.StructType()
    .add("car_id", T.IntegerType(), nullable=False)
    .add("driver_id", T.IntegerType(), nullable=False)
    .add("model_id", T.IntegerType(), nullable=False)
    .add("color_id", T.IntegerType(), nullable=False)
)
