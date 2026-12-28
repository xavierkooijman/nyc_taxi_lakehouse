
from datetime import datetime

import pytest

from nyc_taxi_lakehouse.jobs.silver_to_gold_yellow_taxi import (
    add_dim_location_sks,
    apply_mapping,
    convert_categorical_codes,
)
from nyc_taxi_lakehouse.models.yellow_taxi import MappingsConfig


@pytest.fixture
def yellow_taxi_df(spark):
    data = [
        (
            datetime(2024, 1, 15, 10, 0),
            1,
            2,
            1,
            1,
            "N",
        ),
        (
            datetime(2024, 1, 20, 12, 0),
            2,
            3,
            2,
            2,
            "Y",
        ),
        (
            datetime(2024, 2, 10, 10, 0),
            1,
            3,
            1,
            1,
            "N",
        ),
        (
            datetime(2025, 1, 15, 10, 0),
            1,
            2,
            1,
            1,
            "N",
        ),
    ]

    return spark.createDataFrame(
        data,
        [
            "pickup_datetime",
            "pickup_location_id",
            "dropoff_location_id",
            "vendor_id",
            "rate_code_id",
            "store_and_fwd_flag",
        ],
    )


@pytest.fixture
def locations_df(spark):
    data = [
        (1, 1),
        (2, 2),
        (3, 3),
    ]

    return spark.createDataFrame(
        data,
        ["location_id", "location_sk"],
    )


@pytest.fixture
def mappings():
    return MappingsConfig(
        vendor_id={
            1: "Creative Mobile Technologies, LLC",
            2: "Curb Mobility, LLC",
        },
        rate_code_id={
            1: "Standard rate",
            2: "JFK",
            99: None,
        },
        payment_type_id={
            1: "Credit card",
            2: "Cash",
            5: None,
        },
    )


def test_add_dim_location_sks(yellow_taxi_df, locations_df):
    result = add_dim_location_sks(
        yellow_taxi_df,
        locations_df,
    )

    actual = [
        (
            row.pickup_location_id,
            row.pickup_location_sk,
            row.dropoff_location_id,
            row.dropoff_location_sk,
        )
        for row in result.orderBy("pickup_datetime").select(
            "pickup_location_id",
            "pickup_location_sk",
            "dropoff_location_id",
            "dropoff_location_sk",
        ).collect()
    ]

    assert actual == [
        (1, 1, 2, 2),
        (2, 2, 3, 3),
        (1, 1, 3, 3),
        (1, 1, 2, 2),
    ]


def test_add_dim_location_sks_preserves_unknown_locations(spark):
    yellow_taxi_df = spark.createDataFrame(
        [(999, 1)],
        ["pickup_location_id", "dropoff_location_id"],
    )

    locations_df = spark.createDataFrame(
        [(1, 1)],
        ["location_id", "location_sk"],
    )

    result = add_dim_location_sks(
        yellow_taxi_df,
        locations_df,
    ).first()

    assert result.pickup_location_sk is None
    assert result.dropoff_location_sk == 1


def test_apply_mapping(spark):
    df = spark.createDataFrame(
        [(1,), (2,), (99,), (100,)],
        ["vendor_id"],
    )

    result = apply_mapping(
        df,
        "vendor_id",
        "vendor",
        {
            1: "Vendor A",
            2: "Vendor B",
            99: None,
        },
    )

    actual = [
        (row.vendor_id, row.vendor)
        for row in result.collect()
    ]

    assert actual == [
        (1, "Vendor A"),
        (2, "Vendor B"),
        (99, None),
        (100, None),
    ]


def test_convert_categorical_codes(spark, mappings):
    df = spark.createDataFrame(
        [
            (1, 1, 1, "Y"),
            (2, 2, 2, "N"),
            (1, 99, 5, None),
        ],
        [
            "vendor_id",
            "rate_code_id",
            "payment_type_id",
            "store_and_fwd_flag",
        ],
    )

    result = convert_categorical_codes(df, mappings)

    actual = [
        (
            row.vendor,
            row.rate_code,
            row.payment_type,
            row.is_store_and_forward,
        )
        for row in result.collect()
    ]

    assert actual == [
        (
            "Creative Mobile Technologies, LLC",
            "Standard rate",
            "Credit card",
            True,
        ),
        (
            "Curb Mobility, LLC",
            "JFK",
            "Cash",
            False,
        ),
        (
            "Creative Mobile Technologies, LLC",
            None,
            None,
            None,
        ),
    ]
