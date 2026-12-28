from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from nyc_taxi_lakehouse.models.taxi_zones import TaxiZonesConfig
from nyc_taxi_lakehouse.utils.config import load_config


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

def main():
    cfg = load_config("taxi_zones_config.yml", TaxiZonesConfig)

    spark = (
        SparkSession.builder
        .appName("NYC Taxi Zones Pipeline")
        .getOrCreate()
    )

    df = read_silver(spark, cfg.storage.tables.silver_taxi_zones)

    df = add_surrogate_key(df)

    count = write_to_gold(
        spark,
        df,
        cfg.storage.tables.gold_taxi_zones
    )

    spark.stop()


if __name__ == "__main__":
    main()