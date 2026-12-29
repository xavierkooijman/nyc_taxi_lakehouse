import argparse
import logging
from pathlib import Path
from time import perf_counter

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from nyc_taxi_lakehouse.models.taxi_zones import TaxiZonesConfig
from nyc_taxi_lakehouse.observability.logging import configure_logging
from nyc_taxi_lakehouse.utils.config import load_config

logger = logging.getLogger(__name__)


def read_silver(spark: SparkSession, table_name: str) -> DataFrame:
    return spark.table(table_name)

def add_surrogate_key(df: DataFrame) -> DataFrame:
    return(
        df
        .withColumn(
            "location_sk",
            F.col("location_id")
        )
    )

def write_to_gold(spark: SparkSession, df: DataFrame, table_name: str) -> int:
    namespace, _ = table_name.split(".")
    
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {namespace}")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {table_name} (
            location_sk INT,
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

        tables = cfg.storage.tables

        spark = (
            SparkSession.builder
            .appName("NYC Taxi Zones Pipeline")
            .getOrCreate()
        )

        logger.info(
            "silver_read_started",
            extra={
                "fields": {
                    "source_table": tables.silver_taxi_zones
                }
            }
        )

        df = read_silver(spark, tables.silver_taxi_zones)

        rows_in = df.count()

        logger.info(
            "silver_read_completed",
            extra={
                "fields": {
                    "source_table": tables.silver_taxi_zones,
                    "rows_in": rows_in
                }
            }
        )

        df = add_surrogate_key(df)

        logger.info(
            "gold_write_started",
            extra={
                "fields": {
                    "target_table": tables.gold_taxi_zones
                }
            }
        )

        rows_out = write_to_gold(
            spark,
            df,
            tables.gold_taxi_zones
        )

        logger.info(
            "gold_write_completed",
            extra={
                "fields": {
                    "target_table": tables.gold_taxi_zones,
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
    parser = argparse.ArgumentParser(description="Silver to Gold job for Taxi Zones data")
    parser.add_argument(
        "--config",
        type=str,
        default="config/taxi_zones_config.yml",
        help="Path for the pipeline configuration file",
    )
    args = parser.parse_args()

    cfg = load_config(Path(args.config), TaxiZonesConfig)
    main(cfg)