import argparse
import logging
from pathlib import Path
from time import perf_counter

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from nyc_taxi_lakehouse.models.taxi_zones import QualityConfig, StorageConfig, TaxiZonesConfig
from nyc_taxi_lakehouse.observability.logging import configure_logging
from nyc_taxi_lakehouse.schemas.yellow_taxi import TAXI_ZONES
from nyc_taxi_lakehouse.utils.config import load_config

AIRPORT_LOCATION_IDS = [1, 132, 138]
logger = logging.getLogger(__name__)


def read_bronze_taxi_zones(spark: SparkSession, storage_cfg: StorageConfig) -> DataFrame:

    path = f"s3a://{storage_cfg.buckets.bronze}/{storage_cfg.paths.bronze_taxi_zones}"
    return spark.read.schema(TAXI_ZONES).format("csv").load(path)

def rename(df: DataFrame) -> DataFrame:
    return (
        df
        # rename to snake_case
        .withColumnRenamed("LocationID", "location_id")
        .withColumnRenamed("Borough", "borough")
        .withColumnRenamed("Zone", "zone")
    )

def validate(df: DataFrame, quality: QualityConfig) -> DataFrame:

    min_id, max_id = quality.location_id_range
    valid_df = df.filter(
        F.col("borough").isin(quality.valid_boroughs)
        & F.col("service_zone").isin(quality.valid_service_zones)
        & F.col("location_id").between(min_id, max_id)
    )

    return valid_df

def add_derived_columns(df: DataFrame) -> DataFrame:

    return (
        df
        .withColumn(
            "is_airport",
            F.col("location_id").isin(AIRPORT_LOCATION_IDS)
        )
    )

def write_to_silver(spark: SparkSession, df: DataFrame, table_name: str) -> int:

    namespace, _ = table_name.split(".")
    
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            location_id INT,
            borough STRING,
            zone STRING,
            service_zone STRING,
            is_airport BOOLEAN
        )
        USING iceberg
    """)

    df = df.persist()

    count = df.count()
    df.writeTo(table_name).overwrite(F.lit(True))

    df.unpersist()

    return count

def main(cfg: TaxiZonesConfig):

    try:
        spark = None
        configure_logging(logger)
        logger.info("job_started")
        start = perf_counter()

        storage_cfg = cfg.storage

        spark = (
            SparkSession.builder
            .appName("NYC Taxi Zones Pipeline")
            .getOrCreate()
        )

        logger.info(
            "bronze_read_started",
            extra={
                "fields": {
                    "source_path": storage_cfg.paths.bronze_taxi_zones
                }
            }
        )

        df = read_bronze_taxi_zones(spark, storage_cfg)

        rows_in = df.count()

        logger.info(
            "bronze_read_completed",
            extra={
                "fields": {
                    "source_path": storage_cfg.paths.bronze_taxi_zones,
                    "rows_in": rows_in
                }
            }
        )

        renamed_df = rename(df)

        valid_df = validate(renamed_df, cfg.silver.quality)

        enriched_df = add_derived_columns(valid_df)

        logger.info(
            "silver_write_started",
            extra={
                "fields": {
                    "target_table": storage_cfg.tables.silver_taxi_zones
                }
            }
        )

        rows_out = write_to_silver(spark, enriched_df, storage_cfg.tables.silver_taxi_zones)

        logger.info(
            "silver_write_completed",
            extra={
                "fields": {
                    "target_table": storage_cfg.tables.silver_taxi_zones,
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
                    "rows_in": rows_in,
                    "rows_out": rows_out,
                    "rows_dropped": rows_dropped,
                    "duration_seconds": duration_seconds
                }
            }
        )

    except Exception:
        logger.exception("job_failed")
        raise

    finally:
        if spark is not None:
            spark.stop()

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Bronze to Silver job for Taxi Zones data")
    parser.add_argument(
        "--config",
        type=str,
        default="config/taxi_zones_config.yml",
        help="Path for the pipeline configuration file",
    )
    args = parser.parse_args()

    cfg = load_config(Path(args.config), TaxiZonesConfig)
    main(cfg)