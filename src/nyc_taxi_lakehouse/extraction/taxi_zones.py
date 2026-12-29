import argparse
import os
from pathlib import Path

from dotenv import load_dotenv

from nyc_taxi_lakehouse.extraction.extract import extract_to_s3
from nyc_taxi_lakehouse.models.taxi_zones import SourceConfig, StorageConfig, TaxiZonesConfig
from nyc_taxi_lakehouse.storage.s3 import S3Client
from nyc_taxi_lakehouse.utils.config import load_config

load_dotenv()

def main(source: SourceConfig, storage: StorageConfig):
    endpoint_url = os.getenv(
        "S3_ENDPOINT_URL",
        "http://object-store:9000",
    )
    region_name = os.environ["AWS_REGION"]
    s3_client = S3Client(endpoint_url, region_name)
    
    extract_to_s3(
        source_url=source.taxi_zones_url,
        bucket=storage.buckets.bronze,
        key=storage.paths.bronze_taxi_zones,
        s3_client=s3_client
    )

if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Extract taxi zones data")
    parser.add_argument(
        "--config",
        type=str,
        default="config/taxi_zones_config.yml",
        help="Path for the pipeline configuration file",
    )
    args = parser.parse_args()

    cfg = load_config(Path(args.config), TaxiZonesConfig)
    main(cfg.source, cfg.storage)