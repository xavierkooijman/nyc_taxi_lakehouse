from datetime import datetime

import pytest
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

from nyc_taxi_lakehouse.jobs.bronze_to_silver_yellow_taxi import (
    add_derived_columns,
    cast_and_rename,
    drop_columns,
    validate,
)
from nyc_taxi_lakehouse.models.yellow_taxi import (
    CategoricalValues,
    QualityConfig,
    QualityThresholds,
)


@pytest.fixture
def quality_config():
    thresholds = QualityThresholds(
        min_passenger_count=1,
        max_passenger_count=6,
        min_trip_distance_exclusive=0,
        min_fare_amount_exclusive=0,
        min_extra=0,
        min_mta_tax=0,
        min_tip_amount=0,
        min_tolls_amount=0,
        min_improvement_surcharge=0,
        min_total_amount_exclusive=0,
        min_congestion_surcharge=0,
        min_airport_fee=0,
        min_cbd_congestion_fee=0,
    )

    categorical_values = CategoricalValues(
        vendor_id=[1, 2],
        rate_code_id=[1, 2, 3, 4, 5, 6],
        store_and_fwd_flag=["Y", "N"],
        payment_type_id=[1, 2, 3, 4, 5, 6],
    )

    return QualityConfig(
        thresholds=thresholds,
        categorical_values=categorical_values,
    )


@pytest.fixture
def taxi_schema():
    return StructType([
        StructField("vendor_id", IntegerType(), True),
        StructField("pickup_datetime", TimestampType(), True),
        StructField("dropoff_datetime", TimestampType(), True),
        StructField("passenger_count", IntegerType(), True),
        StructField("trip_distance_miles", DoubleType(), True),
        StructField("rate_code_id", IntegerType(), True),
        StructField("store_and_fwd_flag", StringType(), True),
        StructField("pickup_location_id", IntegerType(), True),
        StructField("dropoff_location_id", IntegerType(), True),
        StructField("payment_type_id", IntegerType(), True),
        StructField("fare_amount", DoubleType(), True),
        StructField("extra", DoubleType(), True),
        StructField("mta_tax", DoubleType(), True),
        StructField("tip_amount", DoubleType(), True),
        StructField("tolls_amount", DoubleType(), True),
        StructField("improvement_surcharge", DoubleType(), True),
        StructField("total_amount", DoubleType(), True),
        StructField("congestion_surcharge", DoubleType(), True),
        StructField("airport_fee", DoubleType(), True),
        StructField("cbd_congestion_fee", DoubleType(), True),
    ])


@pytest.fixture
def valid_taxi_record():
    return {
        "vendor_id": 1,
        "pickup_datetime": datetime(2024, 1, 15, 10, 0),
        "dropoff_datetime": datetime(2024, 1, 15, 10, 30),
        "passenger_count": 2,
        "trip_distance_miles": 10.0,
        "rate_code_id": 1,
        "store_and_fwd_flag": "N",
        "pickup_location_id": 1,
        "dropoff_location_id": 2,
        "payment_type_id": 1,
        "fare_amount": 30.0,
        "extra": 0.0,
        "mta_tax": 0.0,
        "tip_amount": 6.0,
        "tolls_amount": 0.0,
        "improvement_surcharge": 0.0,
        "total_amount": 36.0,
        "congestion_surcharge": 0.0,
        "airport_fee": 0.0,
        "cbd_congestion_fee": 0.0,
    }


@pytest.fixture
def valid_taxi_df(spark, taxi_schema, valid_taxi_record):
    return spark.createDataFrame([valid_taxi_record], schema=taxi_schema)


def test_drop_columns(spark):
    df = spark.createDataFrame(
        [(1, "app", 25.0)],
        ["VendorID", "request_source", "fare_amount"],
    )

    result = drop_columns(df)

    assert "request_source" not in result.columns
    assert result.columns == ["VendorID", "fare_amount"]


def test_cast_and_rename(spark):
    df = spark.createDataFrame(
        [
            (
                1,
                datetime(2024, 1, 15, 10, 0),
                datetime(2024, 1, 15, 10, 30),
                2.0,
                1.0,
                10,
                20,
                0.5,
                5.0,
                1.0,
            )
        ],
        [
            "VendorID",
            "tpep_pickup_datetime",
            "tpep_dropoff_datetime",
            "passenger_count",
            "RatecodeID",
            "PULocationID",
            "DOLocationID",
            "Airport_fee",
            "trip_distance",
            "payment_type",
        ],
    )

    result = cast_and_rename(df)

    assert "VendorID" not in result.columns
    assert "tpep_pickup_datetime" not in result.columns
    assert "trip_distance" not in result.columns
    assert "payment_type" not in result.columns

    assert "vendor_id" in result.columns
    assert "pickup_datetime" in result.columns
    assert "dropoff_datetime" in result.columns
    assert "payment_type_id" in result.columns
    assert "trip_distance_miles" in result.columns
    assert "airport_fee" in result.columns

    assert result.schema["passenger_count"].dataType == IntegerType()
    assert result.schema["rate_code_id"].dataType == IntegerType()
    assert result.schema["payment_type_id"].dataType == IntegerType()

def test_cast_and_rename_values(spark):
    df = spark.createDataFrame(
        [(2.0, 1.0, 3.0)],
        ["passenger_count", "RatecodeID", "payment_type"],
    )

    result = cast_and_rename(df).first()

    assert result["passenger_count"] == 2
    assert result["rate_code_id"] == 1
    assert result["payment_type_id"] == 3

def test_validate_accepts_valid_record(
    spark,
    taxi_schema,
    valid_taxi_record,
    quality_config,
):
    df = spark.createDataFrame([valid_taxi_record], taxi_schema)

    result = validate(
        df,
        location_ids=[1, 2],
        year=2024,
        month=1,
        quality_config=quality_config,
    )

    assert result.count() == 1

@pytest.mark.parametrize(
    "column",
    [
        "pickup_datetime",
        "dropoff_datetime",
        "pickup_location_id",
        "dropoff_location_id",
        "fare_amount",
    ],
)
def test_validate_rejects_null_required_columns(
    spark,
    taxi_schema,
    valid_taxi_record,
    quality_config,
    column,
):
    record = valid_taxi_record.copy()
    record[column] = None

    df = spark.createDataFrame([record], taxi_schema)

    result = validate(df, [1, 2], 2024, 1, quality_config)

    assert result.count() == 0

@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("vendor_id", 99),
        ("rate_code_id", 99),
        ("store_and_fwd_flag", "X"),
        ("payment_type_id", 99),
    ],
)
def test_validate_rejects_invalid_categorical_values(
    spark,
    taxi_schema,
    valid_taxi_record,
    quality_config,
    column,
    value,
):
    record = valid_taxi_record.copy()
    record[column] = value

    df = spark.createDataFrame([record], taxi_schema)

    result = validate(df, [1, 2], 2024, 1, quality_config)

    assert result.count() == 0

@pytest.mark.parametrize(
    ("column", "value"),
    [
        ("passenger_count", 0),
        ("passenger_count", 7),
        ("fare_amount", 0.0),
        ("trip_distance_miles", 0.0),
        ("extra", -1.0),
        ("mta_tax", -1.0),
        ("tip_amount", -1.0),
        ("tolls_amount", -1.0),
        ("improvement_surcharge", -1.0),
        ("total_amount", 0.0),
        ("congestion_surcharge", -1.0),
        ("airport_fee", -1.0),
        ("cbd_congestion_fee", -1.0),
    ],
)
def test_validate_rejects_invalid_numerical_values(
    spark,
    taxi_schema,
    valid_taxi_record,
    quality_config,
    column,
    value,
):
    record = valid_taxi_record.copy()
    record[column] = value

    df = spark.createDataFrame([record], taxi_schema)

    result = validate(df, [1, 2], 2024, 1, quality_config)

    assert result.count() == 0

def test_validate_accepts_null_optional_columns(
    spark,
    taxi_schema,
    valid_taxi_record,
    quality_config,
):
    record = valid_taxi_record.copy()

    record["vendor_id"] = None
    record["rate_code_id"] = None
    record["store_and_fwd_flag"] = None
    record["payment_type_id"] = None
    record["passenger_count"] = None
    record["trip_distance_miles"] = None
    record["extra"] = None

    df = spark.createDataFrame([record], taxi_schema)

    result = validate(df, [1, 2], 2024, 1, quality_config)

    assert result.count() == 1

@pytest.mark.parametrize(
    "column,value",
    [
        ("pickup_datetime", datetime(2023, 12, 31, 23, 59)),
        ("pickup_datetime", datetime(2024, 2, 1, 0, 0)),
        ("dropoff_datetime", datetime(2024, 1, 15, 9, 59)),
        ("dropoff_datetime", datetime(2024, 2, 2, 0, 0)),
    ],
)
def test_validate_rejects_invalid_timestamps(
    spark,
    taxi_schema,
    valid_taxi_record,
    quality_config,
    column,
    value,
):
    record = valid_taxi_record.copy()
    record[column] = value

    df = spark.createDataFrame([record], taxi_schema)

    result = validate(df, [1, 2], 2024, 1, quality_config)

    assert result.count() == 0

@pytest.mark.parametrize(
    "column,value",
    [
        ("pickup_location_id", 999),
        ("dropoff_location_id", 999),
    ],
)
def test_validate_rejects_unknown_locations(
    spark,
    taxi_schema,
    valid_taxi_record,
    quality_config,
    column,
    value,
):
    record = valid_taxi_record.copy()
    record[column] = value

    df = spark.createDataFrame([record], taxi_schema)

    result = validate(df, [1, 2], 2024, 1, quality_config)

    assert result.count() == 0


def test_add_derived_columns(
    valid_taxi_df,
):
    result = add_derived_columns(valid_taxi_df).first()

    assert result["trip_duration_minutes"] == pytest.approx(30.0)
    assert result["speed_mph"] == pytest.approx(20.0)
    assert result["fare_per_mile"] == pytest.approx(3.0)
    assert result["fare_per_minute"] == pytest.approx(1.0)
    assert result["tip_percentage"] == pytest.approx(20.0)

def test_add_derived_columns_handles_zero_denominators(
    spark,
    taxi_schema,
    valid_taxi_record,
):
    record = valid_taxi_record.copy()
    record["trip_distance_miles"] = 0.0
    record["dropoff_datetime"] = record["pickup_datetime"]
    record["fare_amount"] = 0.0

    df = spark.createDataFrame([record], taxi_schema)

    result = add_derived_columns(df).first()

    assert result["trip_duration_minutes"] == 0
    assert result["speed_mph"] is None
    assert result["fare_per_mile"] is None
    assert result["fare_per_minute"] is None
    assert result["tip_percentage"] is None