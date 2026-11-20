from datetime import datetime

import pytest
from pyspark.sql import functions as F

from conftest import make_trip
from pipeline.transform import add_rejection_reason, enrich, month_bounds, standardize


def reasons(raw_df, rows, year=2024, month=1):
    df = add_rejection_reason(standardize(raw_df(rows)), year, month)
    return [r["reject_reason"] for r in df.collect()]


def test_month_bounds_handles_december():
    assert month_bounds(2024, 12) == (datetime(2024, 12, 1), datetime(2025, 1, 1))


def test_standardize_renames_and_casts(raw_df):
    df = standardize(raw_df([make_trip()]))
    assert "pickup_ts" in df.columns and "pickup_location_id" in df.columns
    assert dict(df.dtypes)["passenger_count"] == "int"
    assert df.first()["airport_fee"] == 0.0  # resolved case-insensitively from "Airport_fee"


def test_standardize_fails_on_missing_required_column(raw_df):
    with pytest.raises(ValueError, match="missing required columns"):
        standardize(raw_df([make_trip()]).drop("fare_amount"))


def test_valid_trip_has_no_rejection_reason(raw_df):
    assert reasons(raw_df, [make_trip()]) == [None]


@pytest.mark.parametrize(
    "trip, expected",
    [
        (make_trip(pickup=None), "missing_timestamp"),
        (make_trip(pu=None), "missing_location"),
        (make_trip(pickup=datetime(2023, 12, 31, 23, 0)), "pickup_outside_month"),
        (make_trip(minutes=0), "non_positive_duration"),
        (make_trip(minutes=0.5), "duration_out_of_range"),
        (make_trip(minutes=400), "duration_out_of_range"),
        (make_trip(distance=0.0), "invalid_distance"),
        (make_trip(distance=450.0), "invalid_distance"),
        (make_trip(fare=-10.0), "invalid_fare"),
        (make_trip(passengers=0.0), "invalid_passenger_count"),
        (make_trip(minutes=5, distance=20.0), "unrealistic_speed"),  # 240 mph
    ],
)
def test_cleaning_rules(raw_df, trip, expected):
    assert reasons(raw_df, [trip]) == [expected]


def test_missing_passenger_count_is_allowed(raw_df):
    assert reasons(raw_df, [make_trip(passengers=None)]) == [None]


def test_enrich_adds_derived_columns_and_zones(raw_df, zones_df):
    df = enrich(standardize(raw_df([make_trip(minutes=30, distance=6.0, fare=20.0, tip=4.0)])),
                zones_df)
    row = df.first()
    assert row["trip_duration_min"] == 30.0
    assert row["avg_speed_mph"] == 12.0
    assert row["tip_pct"] == 20.0
    assert row["pickup_hour"] == 8
    assert row["pickup_day_of_week"] == "Monday"
    assert row["is_weekend"] is False
    assert row["payment_type_desc"] == "Credit Card"
    assert (row["pickup_borough"], row["pickup_zone"]) == ("Manhattan", "Midtown Center")


def test_enrich_marks_unknown_zones(raw_df, zones_df):
    row = enrich(standardize(raw_df([make_trip(pu=999)])), zones_df).first()
    assert row["pickup_zone"] == "Unknown"


def test_zero_fare_gives_null_tip_pct(raw_df, zones_df):
    row = enrich(standardize(raw_df([make_trip(fare=0.0, tip=0.0)])), zones_df).first()
    assert row["tip_pct"] is None


def test_duplicates_are_removed_by_natural_key(raw_df):
    from pipeline.transform import DEDUP_KEY

    df = standardize(raw_df([make_trip(), make_trip(), make_trip(pu=132)]))
    assert df.dropDuplicates(DEDUP_KEY).count() == 2
    assert df.where(F.col("pickup_location_id") == 161).count() == 2
