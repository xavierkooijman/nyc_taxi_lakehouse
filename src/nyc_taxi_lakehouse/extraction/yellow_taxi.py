import argparse
import os
from pathlib import Path

from dotenv import load_dotenv

from nyc_taxi_lakehouse.extraction.extract import extract_to_s3
from nyc_taxi_lakehouse.models.yellow_taxi import SourceConfig, StorageConfig, YellowTaxiConfig
from nyc_taxi_lakehouse.storage.s3 import S3Client
from nyc_taxi_lakehouse.utils.config import load_config

load_dotenv()

def main(source: SourceConfig, storage: StorageConfig, year: int, month: int):
    endpoint_url = os.getenv(
        "S3_ENDPOINT_URL",
        "http://object-store:9000",
    )
    region_name = os.environ["AWS_REGION"]
    s3_client = S3Client(endpoint_url, region_name)
    
    extract_to_s3(
        source_url=f"{source.yellow_taxi_url_without_date}{year}-{month}.parquet",
        bucket=storage.buckets.bronze,
        key=f"{storage.paths.bronze_yellow_taxi}/year={year}/month={month}/yellow_tripdata_{year}-{month}.parquet",
        s3_client=s3_client
    )

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Extract NYC Yellow Taxi data")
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
    main(cfg.source, cfg.storage, args.year, args.month)