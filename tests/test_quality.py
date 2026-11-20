from datetime import datetime

from conftest import make_trip
from pipeline.quality import run_checks
from pipeline.transform import enrich, standardize


def processed(raw_df, zones_df, rows):
    return enrich(standardize(raw_df(rows)), zones_df)


def by_name(results):
    return {r.name: r for r in results}


def test_clean_data_passes_all_checks(raw_df, zones_df):
    rows = [make_trip(pickup=datetime(2024, 1, d, 9)) for d in range(1, 11)]
    results = run_checks(processed(raw_df, zones_df, rows), 2024, 1, raw_rows=10,
                         min_retention_ratio=0.8)
    assert all(r.passed for r in results)


def test_negative_fare_and_out_of_month_are_caught(raw_df, zones_df):
    rows = [make_trip(), make_trip(fare=-5.0, pickup=datetime(2024, 1, 2)),
            make_trip(pickup=datetime(2024, 2, 1, 1))]
    results = by_name(run_checks(processed(raw_df, zones_df, rows), 2024, 1, raw_rows=3,
                                 min_retention_ratio=0.5))
    assert not results["no_negative_fares"].passed
    assert not results["pickups_within_month"].passed


def test_duplicates_are_caught(raw_df, zones_df):
    results = by_name(run_checks(processed(raw_df, zones_df, [make_trip(), make_trip()]),
                                 2024, 1, raw_rows=2, min_retention_ratio=0.5))
    assert not results["no_duplicate_trips"].passed
    assert results["no_duplicate_trips"].observed == 1


def test_low_retention_fails(raw_df, zones_df):
    results = by_name(run_checks(processed(raw_df, zones_df, [make_trip()]), 2024, 1,
                                 raw_rows=10, min_retention_ratio=0.8))
    assert not results["retention_ratio"].passed


def test_unknown_zone_share_is_a_warning_not_critical(raw_df, zones_df):
    results = by_name(run_checks(processed(raw_df, zones_df, [make_trip(pu=999)]), 2024, 1,
                                 raw_rows=1, min_retention_ratio=0.5))
    check = results["unknown_zone_share"]
    assert not check.passed and not check.critical
