from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from nyc_taxi_lakehouse.models.taxi_zones import QualityConfig, StorageConfig, TaxiZonesConfig
from nyc_taxi_lakehouse.schemas.yellow_taxi import TAXI_ZONES
from nyc_taxi_lakehouse.utils.config import load_config

AIRPORT_LOCATION_IDS = [1, 132, 138]


def read_bronze_taxi_zones(spark: SparkSession, storage_cfg: StorageConfig) -> DataFrame:

    path = f"s3a://{storage_cfg.paths.bronze_taxi_zones}"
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

def main():
    cfg = load_config("taxi_zones_config.yml", TaxiZonesConfig)
    storage_cfg = cfg.storage

    spark = (
        SparkSession.builder
        .appName("NYC Taxi Zones Pipeline")
        .getOrCreate()
    )

    df = read_bronze_taxi_zones(spark, storage_cfg)

    renamed_df = rename(df)

    valid_df = validate(renamed_df, cfg.silver.quality)

    enriched_df = add_derived_columns(valid_df)

    count = write_to_silver(spark, enriched_df, storage_cfg.tables.silver_taxi_zones)

    spark.stop()

if __name__ == "__main__":
    main()