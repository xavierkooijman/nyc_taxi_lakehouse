import yaml
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from nyc_taxi_lakehouse.models import (
    PipelineConfig,
    QualityThresholds,
    SilverConfig,
    StorageConfig,
    StoragePaths,
)
from nyc_taxi_lakehouse.schemas.yellow_taxi import (
    BRONZE_YELLOW_TAXI,
    TAXI_ZONES,
)


def load_config() -> PipelineConfig:
    with open("/app/config/pipeline_config.yml") as f:
        config = yaml.safe_load(f)

    return PipelineConfig(
        storage=StorageConfig(
            paths=StoragePaths(**config["storage"]["paths"])
        ),
        silver=SilverConfig(
            quality_thresholds=QualityThresholds(
                **config["silver"]["quality_thresholds"]
            )
        ),
    )

def read_bronze_yellow_taxi(
    spark: SparkSession,
    year: int,
    month: int,
    storage_cfg: StorageConfig,
) -> DataFrame:

    path = f"s3a://{storage_cfg.paths.bronze_yellow_taxi}/year={year}/month={month}"

    return spark.read.schema(BRONZE_YELLOW_TAXI).format("parquet").load(path)

def read_bronze_taxi_zones(spark: SparkSession, storage_cfg: StorageConfig) -> DataFrame:

    path = f"s3a://{storage_cfg.paths.bronze_taxi_zones}"

    return spark.read.schema(TAXI_ZONES).format("parquet").load(path)

def cast_and_rename(df: DataFrame) -> DataFrame:
    return (
        df
        # rename to snake_case
        .withColumnRenamed("VendorID", "vendor_id")
        .withColumnRenamed("tpep_pickup_datetime", "pickup_datetime")
        .withColumnRenamed("tpep_dropoff_datetime", "dropoff_datetime")
        .withColumnRenamed("RatecodeID", "rate_code_id")
        .withColumnRenamed("PULocationID", "pickup_location_id")
        .withColumnRenamed("DOLocationID", "dropoff_location_id")
        .withColumnRenamed("Airport_fee", "airport_fee")
        .withColumnRenamed("trip_distance", "trip_distance_miles")
        # cast to correct types
        .withColumn("passenger_count", F.col("passenger_count").cast(IntegerType()))
        .withColumn("rate_code_id", F.col("rate_code_id").cast(IntegerType()))
        .withColumn("payment_type", F.col("payment_type").cast(IntegerType()))
    )

def validate(
    df: DataFrame,
    location_ids: list[int],
    year: int,
    month: int,
    quality_thresholds: QualityThresholds,
) -> tuple[DataFrame, DataFrame]:

    required_columns = (
        F.col("pickup_datetime").isNotNull() 
        & F.col("dropoff_datetime").isNotNull() 
        & F.col("pickup_location_id").isNotNull() 
        & F.col("dropoff_location_id").isNotNull() 
        & F.col("fare_amount").isNotNull()
    )

    categorical_columns_in_expected_values = (
        (F.col("vendor_id").isNull() | F.col("vendor_id").isin(1, 2, 6, 7)) 
        & (F.col("rate_code_id").isNull() | F.col("rate_code_id").isin(1, 2, 3, 4, 5, 6, 99)) 
        & (F.col("store_and_fwd_flag").isNull() | F.col("store_and_fwd_flag").isin("Y", "N")) 
        & (F.col("payment_type").isNull() | F.col("payment_type").isin(0, 1, 2, 3, 4, 5, 6)) 
    )

    numerical_columns_within_thresholds = (
        (
            F.col("passenger_count").isNull() 
            | ((F.col("passenger_count") >= quality_thresholds.min_passenger_count)
            & (F.col("passenger_count") <= quality_thresholds.max_passenger_count))
        )
        & (
            F.col("trip_distance").isNull()
            | F.col("trip_distance") > quality_thresholds.min_trip_distance_exclusive
        )
        & (F.col("extra").isNull() | (F.col("extra") >= quality_thresholds.min_extra))
        & (F.col("mta_tax").isNull() | (F.col("mta_tax") >= quality_thresholds.min_mta_tax))
        & (
            F.col("tip_amount").isNull()
            | (F.col("tip_amount") >= quality_thresholds.min_tip_amount)
        )
        & (
            F.col("tolls_amount").isNull() 
            | (F.col("tolls_amount") >= quality_thresholds.min_tolls_amount)
        )
        & (
            F.col("improvement_surcharge").isNull()
            | (F.col("improvement_surcharge") >= quality_thresholds.min_improvement_surcharge)
        )
        & (
            F.col("total_amount").isNull()
            | (F.col("total_amount") > quality_thresholds.min_total_amount_exclusive)
        )
        & (
            F.col("congestion_surcharge").isNull()
            | (F.col("congestion_surcharge") >= quality_thresholds.min_congestion_surcharge)
        )
        & (
            F.col("airport_fee").isNull()
            | (F.col("airport_fee") >= quality_thresholds.min_airport_fee)
        )
        & (
            F.col("cbd_congestion_fee").isNull()
            | (F.col("cbd_congestion_fee") >= quality_thresholds.min_cbd_congestion_fee)
        )
    )

    start_ts = F.make_timestamp(F.lit(year), F.lit(month), F.lit(1))
    dropoff_limit_ts = F.date_add(F.add_months(start_ts, 1), 1)

    temporal_columns_in_expected_values = (
        (F.col("dropoff_datetime") >= F.col("pickup_datetime"))
        & (F.month("pickup_datetime") == month)
        & (F.col("dropoff_datetime") >= start_ts)
        & (F.col("dropoff_datetime") < dropoff_limit_ts)
    )

    locations_exist = (
        F.col("pickup_location_id").isin(location_ids) 
        & F.col("dropoff_location_id").isin(location_ids)
    )

    return df.filter(
        required_columns
        & categorical_columns_in_expected_values
        & numerical_columns_within_thresholds
        & temporal_columns_in_expected_values
        & locations_exist
    )

def get_location_ids(zones: DataFrame) -> list[int]:
    return [
        row["LocationID"]
        for row in zones.select("LocationID").distinct().collect()
    ]

def add_derived_columns(df: DataFrame, year: int, month: int) -> DataFrame:

    return (
        df
        .withColumn(
            "trip_duration_minutes",
            (F.unix_timestamp(F.col("dropoff_datetime"))
            - F.unix_timestamp(F.col("pickup_datetime"))
            ) / 60  
        )
        .withColumn(
            "speed_mph",
            F.try_divide(
                F.col("trip_distance_miles"),
                F.col("trip_duration_minutes") / 60
            )
        )
        .withColumn(
            "fare_per_mile",
            F.try_divide(
                F.col("fare_amount"),
                F.col("trip_distance_miles")
            )
        )
        .withColumn(
            "fare_per_minute",
            F.try_divide(
                F.col("fare_amount"),
                F.col("trip_duration_minutes")
            )
        )
        .withColumn(
            "tip_percentage",
            F.try_divide(
                F.col("tip_amount"),
                F.col("fare_amount") * 100
            )
        )
        .withColumn(
            "year",
            F.lit(year)
        )
        .withColumn(
            "month",
            F.lit(month)
        )
    )