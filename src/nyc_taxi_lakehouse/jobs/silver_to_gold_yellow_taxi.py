import argparse
import logging
from collections.abc import Mapping
from pathlib import Path
from time import perf_counter

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from nyc_taxi_lakehouse.models.yellow_taxi import MappingsConfig, YellowTaxiConfig
from nyc_taxi_lakehouse.observability.logging import configure_logging
from nyc_taxi_lakehouse.utils.config import load_config

logger = logging.getLogger(__name__)


def read_silver(spark: SparkSession, table_name: str, year: int, month: int) -> DataFrame:
    return (
        spark.table(table_name)
        .filter(
            (F.year(F.col("pickup_datetime")) == year)
            & (F.month(F.col("pickup_datetime")) == month)
        )
    )

def load_dim_location(spark: SparkSession, table_name: str) -> DataFrame:
    return spark.table(table_name)

def add_dim_location_sks(yellow_taxi_df: DataFrame, locations_df: DataFrame) -> DataFrame:

    pickup_locations = locations_df.select(
        F.col("location_sk").alias("pickup_location_sk"),
        F.col("location_id").alias("pickup_location_id")
    )

    dropoff_locations = locations_df.select(
        F.col("location_sk").alias("dropoff_location_sk"),
        F.col("location_id").alias("dropoff_location_id")
    )

    return ( 
        yellow_taxi_df
        .join(pickup_locations, "pickup_location_id", "left")
        .join(dropoff_locations, "dropoff_location_id", "left")
    )

def apply_mapping(
    df: DataFrame,
    source_column: str,
    target_column: str,
    mapping: Mapping[int, str | None],
) -> DataFrame:
    mapping_expr = F.create_map(
        *[
            item
            for key, value in mapping.items()
            for item in (F.lit(key), F.lit(value))
        ]
    )

    return df.withColumn(
        target_column,
        mapping_expr[F.col(source_column)],
    )

def convert_categorical_codes(df: DataFrame, mappings: MappingsConfig):
    df = apply_mapping(df, "vendor_id", "vendor", mappings.vendor_id)
    df = apply_mapping(df, "rate_code_id", "rate_code", mappings.rate_code_id)
    df = apply_mapping(df, "payment_type_id", "payment_type", mappings.payment_type_id)

    df = df.withColumn(
        "is_store_and_forward",
        F.when(F.col("store_and_fwd_flag") == "Y", True)
        .when(F.col("store_and_fwd_flag") == "N", False)
        .otherwise(None),
    )

    return df

def write_to_gold(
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
            tip_percentage DOUBLE,
            pickup_location_sk INT,
            dropoff_location_sk INT,
            vendor STRING,
            rate_code STRING,
            payment_type STRING,
            is_store_and_forward BOOLEAN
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

def main(cfg: YellowTaxiConfig, year: int, month: int):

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

        tables = cfg.storage.tables

        spark = (
            SparkSession.builder
            .appName("NYC Yellow Taxi Pipeline")
            .getOrCreate()
        )

        logger.info(
            "silver_read_started",
            extra={
                "fields": {
                    "year": year,
                    "month": month,
                    "source_table": tables.silver_yellow_taxi
                }
            }
        )

        yellow_taxi_df = read_silver(spark, tables.silver_yellow_taxi, year, month)

        rows_in = yellow_taxi_df.count()

        logger.info(
            "silver_read_completed",
            extra={
                "fields": {
                    "year": year,
                    "month": month,
                    "source_table": tables.silver_yellow_taxi,
                    "rows_in": rows_in
                }
            }
        )

        locations_df = load_dim_location(spark, tables.gold_dim_location)

        df = add_dim_location_sks(yellow_taxi_df, locations_df)

        df = convert_categorical_codes(df, cfg.gold.mappings)

        logger.info(
            "gold_write_started",
            extra={
                "fields": {
                    "year": year,
                    "month": month,
                    "target_table": tables.gold_yellow_taxi
                }
            }
        )

        rows_out = write_to_gold(spark, df, tables.gold_yellow_taxi)

        logger.info(
            "gold_write_completed",
            extra={
                "fields": {
                    "year": year,
                    "month": month,
                    "target_table": tables.gold_yellow_taxi,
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
    parser = argparse.ArgumentParser(description="Silver to Gold job for NYC Yellow Taxi data")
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