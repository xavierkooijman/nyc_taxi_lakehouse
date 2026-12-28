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
            "paths": {
                "bronze_taxi_zones": "bronze/taxi_zones"
            },
            "tables": {
                "silver_taxi_zones": "silver.taxi_zones",
                "gold_taxi_zones": "gold.dim_location"
            },
        },
        "silver": {
            "quality": {
                "valid_boroughs": [
                    "Manhattan",
                    "Brooklyn",
                    "Queens",
                    "Bronx",
                    "EWR",
                ],
                "valid_service_zones": [
                    "Yellow Zone",
                    "Boro Zone",
                    "Airports",
                ],
                "location_id_range": [1, 265],
            }
        },
    }


def test_valid_config(valid_config):
    config = TaxiZonesConfig.model_validate(valid_config)

    assert isinstance(config, TaxiZonesConfig)
    assert config.storage.tables.silver_taxi_zones == "silver.taxi_zones"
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