import pytest
from pydantic import ValidationError

from nyc_taxi_lakehouse.models.yellow_taxi import YellowTaxiConfig


@pytest.fixture
def valid_config():
    return {
        "storage": {
            "paths": {
                "bronze_yellow_taxi": "bronze/yellow_taxi",
                "bronze_taxi_zones": "bronze/taxi_zones",
            },
            "tables": {
                "silver_yellow_taxi": "silver.yellow_taxi",
            },
        },
        "silver": {
            "quality": {
                "thresholds": {
                    "min_passenger_count": 0,
                    "max_passenger_count": 6,
                    "min_trip_distance_exclusive": 0,
                    "min_fare_amount_exclusive": 0,
                    "min_extra": 0,
                    "min_mta_tax": 0,
                    "min_tip_amount": 0,
                    "min_tolls_amount": 0,
                    "min_improvement_surcharge": 0,
                    "min_total_amount_exclusive": 0,
                    "min_congestion_surcharge": 0,
                    "min_airport_fee": 0,
                    "min_cbd_congestion_fee": 0,
                },
                "categorical_values": {
                    "vendor_id": [1, 2, 6, 7],
                    "rate_code_id": [1, 2, 3, 4, 5, 6],
                    "store_and_fwd_flag": ["Y", "N"],
                    "payment_type": [1, 2, 3, 4, 5, 6],
                },
            }
        },
    }


def test_valid_config(valid_config):
    config = YellowTaxiConfig.model_validate(valid_config)

    assert isinstance(config, YellowTaxiConfig)
    assert config.storage.tables.silver_yellow_taxi == "silver.yellow_taxi"

    assert config.silver.quality.thresholds.max_passenger_count == 6
    assert config.silver.quality.categorical_values.vendor_id == [1, 2, 6, 7]


def test_missing_required_field(valid_config):
    del valid_config["silver"]["quality"]["thresholds"]["max_passenger_count"]

    with pytest.raises(ValidationError):
        YellowTaxiConfig.model_validate(valid_config)


def test_invalid_table_name(valid_config):
    valid_config["storage"]["tables"]["silver_yellow_taxi"] = "silver-yellow-taxi"

    with pytest.raises(ValidationError):
        YellowTaxiConfig.model_validate(valid_config)


def test_extra_fields_forbidden(valid_config):
    valid_config["storage"]["unexpected"] = "value"

    with pytest.raises(ValidationError):
        YellowTaxiConfig.model_validate(valid_config)


def test_config_is_immutable(valid_config):
    config = YellowTaxiConfig.model_validate(valid_config)

    with pytest.raises(ValidationError):
        config.storage.tables.silver_yellow_taxi = "gold.yellow_taxi"