
import pytest

from nyc_taxi_lakehouse.jobs.silver_to_gold_taxi_zones import add_surrogate_key


@pytest.fixture
def taxi_zones_df(spark):
    data = [
        (1, "Manhattan", "Alphabet City", "Yellow Zone", False),
        (2, "Manhattan", "Battery Park", "Yellow Zone", False),
        (264, "EWR", "Newark Airport", "Airports", True),
    ]

    return spark.createDataFrame(
        data,
        ["location_id", "borough", "zone", "service_zone", "is_airport"],
    )

def test_add_surrogate_key(taxi_zones_df):
    result = add_surrogate_key(taxi_zones_df)

    assert "location_sk" in result.columns

    actual = [
        (row.location_id, row.location_sk)
        for row in result.select("location_id", "location_sk").collect()
    ]

    assert actual == [
        (1, 1),
        (2, 2),
        (264, 264),
    ]
