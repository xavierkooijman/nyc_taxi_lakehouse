import argparse
import logging
from pathlib import Path
from time import perf_counter

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from nyc_taxi_lakehouse.models.yellow_taxi import QualityConfig, StorageConfig, YellowTaxiConfig
from nyc_taxi_lakehouse.observability.logging import configure_logging
from nyc_taxi_lakehouse.schemas.yellow_taxi import (
    BRONZE_YELLOW_TAXI,
    TAXI_ZONES,
)
from nyc_taxi_lakehouse.utils.config import load_config

logger = logging.getLogger(__name__)


def read_bronze_yellow_taxi(
    spark: SparkSession,
    year: int,
    month: int,
    storage_cfg: StorageConfig,
) -> DataFrame:

    path = f"s3a://{storage_cfg.buckets.bronze}/{storage_cfg.paths.bronze_yellow_taxi}/year={year}/month={month}"

    return spark.read.schema(BRONZE_YELLOW_TAXI).format("parquet").load(path)

def drop_columns(df: DataFrame) -> DataFrame:
    return df.drop("request_source")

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
        .withColumnRenamed("payment_type", "payment_type_id")
        .withColumnRenamed("Airport_fee", "airport_fee")
        .withColumnRenamed("trip_distance", "trip_distance_miles")
        # cast to correct types
        .withColumn("passenger_count", F.col("passenger_count").cast(IntegerType()))
        .withColumn("rate_code_id", F.col("rate_code_id").cast(IntegerType()))
        .withColumn("payment_type_id", F.col("payment_type_id").cast(IntegerType()))
    )

def get_valid_location_ids(spark: SparkSession, storage_cfg: StorageConfig) -> list[int]:

    path = f"s3a://{storage_cfg.paths.bronze_taxi_zones}"

    zones = spark.read.schema(TAXI_ZONES).format("csv").load(path)
    return [
        row["LocationID"]
        for row in zones.select("LocationID").distinct().collect()
    ]

def validate(
    df: DataFrame,
    location_ids: list[int],
    year: int,
    month: int,
    quality_config: QualityConfig,
) -> DataFrame:

    quality_thresholds = quality_config.thresholds
    categorical_values = quality_config.categorical_values

    required_columns = (
        F.col("pickup_datetime").isNotNull() 
        & F.col("dropoff_datetime").isNotNull() 
        & F.col("pickup_location_id").isNotNull() 
        & F.col("dropoff_location_id").isNotNull() 
        & F.col("fare_amount").isNotNull()
    )

    categorical_columns_in_expected_values = (
        (F.col("vendor_id").isNull() | F.col("vendor_id").isin(categorical_values.vendor_id))
        & (
            F.col("rate_code_id").isNull()
            | F.col("rate_code_id").isin(categorical_values.rate_code_id)
        )
        & (
            F.col("store_and_fwd_flag").isNull()
            | F.col("store_and_fwd_flag").isin(categorical_values.store_and_fwd_flag)
        )
        & (
            F.col("payment_type_id").isNull()
            | F.col("payment_type_id").isin(categorical_values.payment_type_id)
        )
    )

    numerical_columns_within_thresholds = (
        (
            F.col("passenger_count").isNull() 
            | ((F.col("passenger_count") >= quality_thresholds.min_passenger_count)
            & (F.col("passenger_count") <= quality_thresholds.max_passenger_count))
        )
        & (F.col("fare_amount") > quality_thresholds.min_fare_amount_exclusive)
        & (
            F.col("trip_distance_miles").isNull()
            | (F.col("trip_distance_miles") > quality_thresholds.min_trip_distance_exclusive)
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

    start_ts = F.make_timestamp(F.lit(year), F.lit(month), F.lit(1), F.lit(0), F.lit(0), F.lit(0))
    next_month_ts = F.add_months(start_ts, 1)
    dropoff_limit_ts = F.date_add(next_month_ts, 1)

    temporal_columns_in_expected_values = (
        (F.col("dropoff_datetime") >= F.col("pickup_datetime"))
        & (F.col("pickup_datetime") >= start_ts)
        & (F.col("pickup_datetime") < next_month_ts)
        & (F.col("dropoff_datetime") < dropoff_limit_ts)
    )

    locations_exist = (
        F.col("pickup_location_id").isin(location_ids) 
        & F.col("dropoff_location_id").isin(location_ids)
    )

    valid_filters = (
        required_columns
        & categorical_columns_in_expected_values
        & numerical_columns_within_thresholds
        & temporal_columns_in_expected_values
        & locations_exist
    )

    valid_df = df.filter(valid_filters)

    return valid_df

def add_derived_columns(df: DataFrame) -> DataFrame:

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
                F.col("tip_amount") * 100,
                F.col("fare_amount")
            )
        )
    )

def write_to_silver(
    spark: SparkSession,
    df: DataFrame,
    table_name: str,
) -> int:

    namespace, _ = table_name.split(".")

    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            vendor_id INT,
            pickup_datetime TIMESTAMP,
            dropoff_datetime TIMESTAMP,
            passenger_count INT,
            trip_distance_miles DOUBLE,
            rate_code_id INT,
            store_and_fwd_flag STRING,
            pickup_location_id INT,
            dropoff_location_id INT,
            payment_type_id INT,
            fare_amount DOUBLE,
            extra DOUBLE,
            mta_tax DOUBLE,
            tip_amount DOUBLE,
            tolls_amount DOUBLE,
            improvement_surcharge DOUBLE,
            total_amount DOUBLE,
            congestion_surcharge DOUBLE,
            airport_fee DOUBLE,
            cbd_congestion_fee DOUBLE,
            trip_duration_minutes DOUBLE,
            speed_mph DOUBLE,
            fare_per_mile DOUBLE,
            fare_per_minute DOUBLE,
            tip_percentage DOUBLE
        )
        USING iceberg
        PARTITIONED BY (
            months(pickup_datetime)
        )
    """)

    df = df.persist()

    count = df.count()

    df.writeTo(table_name).overwritePartitions()

    df.unpersist()

    return count

def main(cfg: YellowTaxiConfig , year: int, month: int) -> None:

    try:
        spark = None
        configure_logging(logger)
        logger.info(
            "job_started",
            extra={
                "fields": {
                    "year": year,
                    "month": month
                }
            }
        )

        start = perf_counter()

        storage_cfg = cfg.storage

        spark = (
            SparkSession.builder
            .appName("NYC Yellow Taxi Pipeline")
            .getOrCreate()
        )

        logger.info(
            "bronze_read_started",
            extra={
                "fields": {
                    "year": year,
                    "month": month,
                    "source_path": storage_cfg.paths.bronze_yellow_taxi
                }
            }
        )

        df = read_bronze_yellow_taxi(
            spark,
            year,
            month,
            storage_cfg
        )

        rows_in = df.count()

        logger.info(
            "bronze_read_completed",
            extra={
                "fields": {
                    "year": year,
                    "month": month,
                    "source_path": storage_cfg.paths.bronze_yellow_taxi,
                    "rows_in": rows_in
                }
            }
        )

        df = drop_columns(df)

        casted_and_renamed_df = cast_and_rename(df)

        valid_location_ids = get_valid_location_ids(
            spark,
            storage_cfg
        )

        valid_df = validate(
            casted_and_renamed_df,
            valid_location_ids,
            year,
            month,
            cfg.silver.quality
        )

        enriched_df = add_derived_columns(valid_df)

        logger.info(
            "silver_write_started",
            extra={
                "fields": {
                    "year": year,
                    "month": month,
                    "target_table": storage_cfg.tables.silver_yellow_taxi
                }
            }
        )

        rows_out = write_to_silver(
            spark,
            enriched_df,
            storage_cfg.tables.silver_yellow_taxi,
        )

        logger.info(
            "silver_write_completed",
            extra={
                "fields": {
                    "year": year,
                    "month": month,
                    "target_table": storage_cfg.tables.silver_yellow_taxi,
                    "rows_out": rows_out
                }
            }
        )

        rows_dropped = rows_in - rows_out
        duration_seconds = round(perf_counter() - start, 2)

        logger.info(
            "job_completed",
            extra={
                "fields": {
                    "year": year, 
                    "month": month,
                    "rows_in": rows_in,
                    "rows_out": rows_out,
                    "rows_dropped": rows_dropped,
                    "duration_seconds": duration_seconds
                }
            }
        )

    except Exception:
        logger.exception(
            "job_failed",
            extra={"fields": {"year": year, "month": month}},
        )
        raise
    
    finally:
        if spark is not None:
            spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Bronze to Silver job for NYC Yellow Taxi data")
    parser.add_argument("--year", type=int, required=True, help="4-digit year (e.g. 2024)")
    parser.add_argument("--month", type=int, required=True, help="Month 1-12")
    parser.add_argument(
        "--config",
        type=str,
        default="config/yellow_taxi_config.yml",
        help="Path for the pipeline configuration file",
    )
    args = parser.parse_args()

    cfg = load_config(Path(args.config), YellowTaxiConfig)
    main(cfg, args.year, args.month)