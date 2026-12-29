import pytest
from pydantic import ValidationError

from nyc_taxi_lakehouse.models.yellow_taxi import YellowTaxiConfig


@pytest.fixture
def valid_config():
    return {
        "storage": {
            "buckets": {
                "bronze": "bronze",
            },
            "paths": {
                "bronze_yellow_taxi": "yellow_taxi",
                "bronze_taxi_zones": "taxi_zones/taxi_zone_lookup.csv",
            },
            "tables": {
                "silver_yellow_taxi": "silver.yellow_taxi",
                "gold_yellow_taxi": "gold.fct_yellow_taxi_trips",
                "gold_dim_location": "gold.dim_location",
            },
        },
        "source": {
            "yellow_taxi_url_without_date": (
                "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_"
            ),
        },
        "silver": {
            "quality": {
                "thresholds": {
                    "min_passenger_count": 1,
                    "max_passenger_count": 8,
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
                    "rate_code_id": [1, 2, 3, 4, 5, 6, 99],
                    "store_and_fwd_flag": ["Y", "N"],
                    "payment_type_id": [0, 1, 2, 3, 4, 5, 6],
                },
            },
        },
        "gold": {
            "mappings": {
                "vendor_id": {
                    1: "Creative Mobile Technologies, LLC",
                    2: "Curb Mobility, LLC",
                    6: "Myle Technologies Inc",
                    7: "Helix",
                },
                "rate_code_id": {
                    1: "Standard rate",
                    2: "JFK",
                    3: "Newark",
                    4: "Nassau or Westchester",
                    5: "Negotiated fare",
                    6: "Group ride",
                    99: None,
                },
                "payment_type_id": {
                    0: "Flex Fare trip",
                    1: "Credit card",
                    2: "Cash",
                    3: "No charge",
                    4: "Dispute",
                    5: None,
                    6: "Voided trip",
                },
            },
        },
    }


def test_valid_config(valid_config):
    config = YellowTaxiConfig.model_validate(valid_config)

    assert isinstance(config, YellowTaxiConfig)
    assert config.storage.buckets.bronze == "bronze"
    assert config.storage.paths.bronze_yellow_taxi == "yellow_taxi"

    assert config.silver.quality.thresholds.max_passenger_count == 8
    assert config.silver.quality.categorical_values.vendor_id == [1, 2, 6, 7]

    assert config.gold.mappings.rate_code_id[99] is None
    assert config.gold.mappings.payment_type_id[5] is None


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