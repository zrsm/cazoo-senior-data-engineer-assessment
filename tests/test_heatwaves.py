"""Heatwave detection business-rule tests."""

from __future__ import annotations

from tests.helpers import collect_dicts, daily_frame, date_range

from knmi_extremes.event_detection import detect_heatwaves


def test_exactly_five_summer_days_with_three_tropical_qualifies(spark):
    days = date_range("2020-07-01", 5)
    # 25, 30, 31, 30, 26 → 5 summer, 3 tropical
    temps = [25.0, 30.0, 31.0, 30.0, 26.0]
    rows = [(d.isoformat(), t, t - 5) for d, t in zip(days, temps)]
    events = collect_dicts(detect_heatwaves(daily_frame(spark, rows)))
    assert len(events) == 1
    event = events[0]
    assert event["from_date"].isoformat() == "2020-07-01"
    assert event["to_date"].isoformat() == "2020-07-05"
    assert event["duration_days"] == 5
    assert event["tropical_days"] == 3
    assert event["max_temperature_c"] == 31.0


def test_five_summer_days_with_only_two_tropical_does_not_qualify(spark):
    days = date_range("2020-07-01", 5)
    temps = [25.0, 30.0, 30.0, 26.0, 27.0]  # only 2 tropical
    rows = [(d.isoformat(), t, t - 5) for d, t in zip(days, temps)]
    assert collect_dicts(detect_heatwaves(daily_frame(spark, rows))) == []


def test_four_consecutive_summer_days_do_not_qualify(spark):
    days = date_range("2020-07-01", 4)
    temps = [30.0, 31.0, 32.0, 33.0]
    rows = [(d.isoformat(), t, t - 5) for d, t in zip(days, temps)]
    assert collect_dicts(detect_heatwaves(daily_frame(spark, rows))) == []


def test_six_day_continuous_period_produces_one_event(spark):
    days = date_range("2020-08-01", 6)
    temps = [25.0, 30.0, 31.0, 32.0, 26.0, 27.0]
    rows = [(d.isoformat(), t, t - 5) for d, t in zip(days, temps)]
    events = collect_dicts(detect_heatwaves(daily_frame(spark, rows)))
    assert len(events) == 1
    assert events[0]["duration_days"] == 6
    assert events[0]["from_date"].isoformat() == "2020-08-01"
    assert events[0]["to_date"].isoformat() == "2020-08-06"


def test_exactly_25_is_summer_day(spark):
    days = date_range("2020-07-01", 5)
    temps = [25.0, 25.0, 30.0, 30.0, 30.0]
    rows = [(d.isoformat(), t, t - 5) for d, t in zip(days, temps)]
    events = collect_dicts(detect_heatwaves(daily_frame(spark, rows)))
    assert len(events) == 1
    assert events[0]["duration_days"] == 5


def test_exactly_30_is_tropical_day(spark):
    days = date_range("2020-07-01", 5)
    temps = [25.0, 25.0, 30.0, 30.0, 30.0]
    rows = [(d.isoformat(), t, t - 5) for d, t in zip(days, temps)]
    events = collect_dicts(detect_heatwaves(daily_frame(spark, rows)))
    assert events[0]["tropical_days"] == 3


def test_missing_day_breaks_consecutive_sequence(spark):
    # Two blocks of 5 qualifying days separated by a null day → neither merges.
    rows = [
        ("2020-07-01", 30.0, 20.0),
        ("2020-07-02", 31.0, 20.0),
        ("2020-07-03", 32.0, 20.0),
        ("2020-07-04", 30.0, 20.0),
        ("2020-07-05", 29.0, 20.0),
        ("2020-07-06", None, None),  # gap
        ("2020-07-07", 30.0, 20.0),
        ("2020-07-08", 31.0, 20.0),
        ("2020-07-09", 32.0, 20.0),
        ("2020-07-10", 30.0, 20.0),
        ("2020-07-11", 29.0, 20.0),
    ]
    events = collect_dicts(detect_heatwaves(daily_frame(spark, rows)))
    assert len(events) == 2
    assert events[0]["from_date"].isoformat() == "2020-07-01"
    assert events[0]["to_date"].isoformat() == "2020-07-05"
    assert events[1]["from_date"].isoformat() == "2020-07-07"
    assert events[1]["to_date"].isoformat() == "2020-07-11"


def test_non_summer_day_separates_two_events(spark):
    rows = [
        ("2020-07-01", 30.0, 20.0),
        ("2020-07-02", 31.0, 20.0),
        ("2020-07-03", 32.0, 20.0),
        ("2020-07-04", 30.0, 20.0),
        ("2020-07-05", 29.0, 20.0),
        ("2020-07-06", 24.9, 18.0),  # breaks sequence
        ("2020-07-07", 30.0, 20.0),
        ("2020-07-08", 31.0, 20.0),
        ("2020-07-09", 32.0, 20.0),
        ("2020-07-10", 30.0, 20.0),
        ("2020-07-11", 29.0, 20.0),
    ]
    events = collect_dicts(detect_heatwaves(daily_frame(spark, rows)))
    assert len(events) == 2


def test_event_max_temperature_and_inclusive_duration(spark):
    rows = [
        ("2020-07-01", 25.0, 15.0),
        ("2020-07-02", 34.5, 18.0),
        ("2020-07-03", 30.0, 18.0),
        ("2020-07-04", 30.0, 18.0),
        ("2020-07-05", 26.0, 16.0),
    ]
    events = collect_dicts(detect_heatwaves(daily_frame(spark, rows)))
    assert events[0]["max_temperature_c"] == 34.5
    assert events[0]["duration_days"] == 5
    assert (
        (events[0]["to_date"] - events[0]["from_date"]).days + 1
        == events[0]["duration_days"]
    )
