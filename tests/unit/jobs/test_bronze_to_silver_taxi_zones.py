import pytest

from nyc_taxi_lakehouse.jobs.bronze_to_silver_taxi_zones import (
    add_derived_columns,
    rename,
    validate,
)
from nyc_taxi_lakehouse.models.taxi_zones import QualityConfig


@pytest.fixture
def quality_config():
    return QualityConfig(
        valid_boroughs=["Manhattan", "Brooklyn", "Queens", "Bronx", "EWR"],
        valid_service_zones=["Yellow Zone", "Boro Zone", "Airports"],
        location_id_range=(1, 265),
    )


@pytest.fixture
def taxi_zones_df(spark):
    data = [
        (1, "Manhattan", "Alphabet City", "Yellow Zone"),
        (2, "Manhattan", "Battery Park", "Yellow Zone"),
        (3, "Brooklyn", "Bay Ridge", "Boro Zone"),
        (264, "EWR", "Newark Airport", "Airports"),
    ]

    return spark.createDataFrame(
        data,
        ["LocationID", "Borough", "Zone", "service_zone"],
    )


def test_rename(taxi_zones_df):
    result = rename(taxi_zones_df)

    assert result.columns == [
        "location_id",
        "borough",
        "zone",
        "service_zone",
    ]


def test_validate_accepts_valid_rows(taxi_zones_df, quality_config):
    renamed_df = rename(taxi_zones_df)

    result = validate(renamed_df, quality_config)

    assert result.count() == 4


def test_validate_rejects_invalid_borough(spark, quality_config):
    data = [
        (1, "Manhattan", "Alphabet City", "Yellow Zone"),
        (2, "Invalid Borough", "Unknown", "Yellow Zone"),
    ]

    df = spark.createDataFrame(
        data,
        ["location_id", "borough", "zone", "service_zone"],
    )

    result = validate(df, quality_config)

    assert result.count() == 1
    assert result.first()["borough"] == "Manhattan"


def test_validate_rejects_invalid_service_zone(spark, quality_config):
    data = [
        (1, "Manhattan", "Alphabet City", "Yellow Zone"),
        (2, "Brooklyn", "Bay Ridge", "Invalid Zone"),
    ]

    df = spark.createDataFrame(
        data,
        ["location_id", "borough", "zone", "service_zone"],
    )

    result = validate(df, quality_config)

    assert result.count() == 1


@pytest.mark.parametrize(
    "location_id",
    [0, 266, -1, 300],
)
def test_validate_rejects_out_of_range_location_ids(
    spark,
    quality_config,
    location_id,
):
    df = spark.createDataFrame(
        [(location_id, "Manhattan", "Unknown", "Yellow Zone")],
        ["location_id", "borough", "zone", "service_zone"],
    )

    result = validate(df, quality_config)

    assert result.count() == 0


def test_validate_rejects_null_values(spark, quality_config):
    data = [
        (1, None, "Alphabet City", "Yellow Zone"),
        (2, "Manhattan", "Unknown", None),
    ]

    df = spark.createDataFrame(
        data,
        ["location_id", "borough", "zone", "service_zone"],
    )

    result = validate(df, quality_config)

    assert result.count() == 0

def test_add_derived_columns(spark):
    data = [
        (1,),
        (132,),
        (138,),
        (2,),
        (264,),
    ]

    df = spark.createDataFrame(data, ["location_id"])

    result = add_derived_columns(df)

    actual = [
        (row.location_id, row.is_airport)
        for row in result.collect()
    ]

    assert actual == [
        (1, True),
        (132, True),
        (138, True),
        (2, False),
        (264, False),
    ]