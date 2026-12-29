import pytest
from pydantic import ValidationError

from nyc_taxi_lakehouse.models.taxi_zones import (
    Paths,
    TaxiZonesConfig,
)


@pytest.fixture
def valid_config():
    return {
        "storage": {
            "buckets": {
                "bronze": "bronze",
            },
            "paths": {
                "bronze_taxi_zones": "taxi_zones/taxi_zone_lookup.csv",
            },
            "tables": {
                "silver_taxi_zones": "silver.taxi_zones",
                "gold_taxi_zones": "gold.dim_location",
            },
        },
        "source": {
            "taxi_zones_url": (
                "https://d37ci6vzurychx.cloudfront.net/misc/taxi_zone_lookup.csv"
            ),
        },
        "silver": {
            "quality": {
                "valid_boroughs": [
                    "Bronx",
                    "Brooklyn",
                    "EWR",
                    "Manhattan",
                    "N/A",
                    "Queens",
                    "Staten Island",
                    "Unknown",
                ],
                "valid_service_zones": [
                    "EWR",
                    "Airports",
                    "N/A",
                    "Yellow Zone",
                    "Boro Zone",
                ],
                "location_id_range": [1, 265],
            },
        },
    }


def test_valid_config(valid_config):
    config = TaxiZonesConfig.model_validate(valid_config)

    assert isinstance(config, TaxiZonesConfig)

    assert config.storage.buckets.bronze == "bronze"
    assert config.storage.paths.bronze_taxi_zones == (
        "taxi_zones/taxi_zone_lookup.csv"
    )
    assert config.storage.tables.silver_taxi_zones == "silver.taxi_zones"
    assert config.storage.tables.gold_taxi_zones == "gold.dim_location"

    assert config.silver.quality.location_id_range == (1, 265)


def test_invalid_table_name(valid_config):
    valid_config["storage"]["tables"]["silver_taxi_zones"] = "silver-taxi-zones"

    with pytest.raises(ValidationError):
        TaxiZonesConfig.model_validate(valid_config)


def test_invalid_location_id_range(valid_config):
    valid_config["silver"]["quality"]["location_id_range"] = [1, 265, 300]

    with pytest.raises(ValidationError):
        TaxiZonesConfig.model_validate(valid_config)


def test_extra_fields_forbidden(valid_config):
    valid_config["unexpected"] = "value"

    with pytest.raises(ValidationError):
        TaxiZonesConfig.model_validate(valid_config)


def test_config_is_immutable():
    config = Paths(bronze_taxi_zones="warehouse/bronze/taxi_zones")

    with pytest.raises(ValidationError):
        config.bronze_taxi_zones = "another/path"