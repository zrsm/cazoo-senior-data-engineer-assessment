"""Coldwave detection business-rule tests."""

from __future__ import annotations

from tests.helpers import collect_dicts, daily_frame, date_range

from knmi_extremes.event_detection import detect_coldwaves


def test_exactly_five_freezing_days_with_three_high_frost_qualifies(spark):
    days = date_range("2012-02-01", 5)
    # max < 0 each day; three days with min < -10
    maxima = [-1.0, -2.0, -0.5, -3.0, -1.5]
    minima = [-8.0, -12.0, -11.0, -15.0, -9.0]
    rows = [(d.isoformat(), mx, mn) for d, mx, mn in zip(days, maxima, minima)]
    events = collect_dicts(detect_coldwaves(daily_frame(spark, rows)))
    assert len(events) == 1
    event = events[0]
    assert event["from_date"].isoformat() == "2012-02-01"
    assert event["to_date"].isoformat() == "2012-02-05"
    assert event["duration_days"] == 5
    assert event["high_frost_days"] == 3
    assert event["min_temperature_c"] == -15.0


def test_five_freezing_days_with_only_two_high_frost_does_not_qualify(spark):
    days = date_range("2012-02-01", 5)
    maxima = [-1.0, -2.0, -0.5, -3.0, -1.5]
    minima = [-8.0, -12.0, -11.0, -9.0, -9.0]  # only 2 high frost
    rows = [(d.isoformat(), mx, mn) for d, mx, mn in zip(days, maxima, minima)]
    assert collect_dicts(detect_coldwaves(daily_frame(spark, rows))) == []


def test_four_consecutive_freezing_days_do_not_qualify(spark):
    days = date_range("2012-02-01", 4)
    rows = [(d.isoformat(), -1.0, -12.0) for d in days]
    assert collect_dicts(detect_coldwaves(daily_frame(spark, rows))) == []


def test_longer_continuous_period_produces_one_event(spark):
    days = date_range("2012-02-01", 7)
    maxima = [-1.0] * 7
    minima = [-12.0, -11.0, -13.0, -8.0, -9.0, -14.0, -7.0]
    rows = [(d.isoformat(), mx, mn) for d, mx, mn in zip(days, maxima, minima)]
    events = collect_dicts(detect_coldwaves(daily_frame(spark, rows)))
    assert len(events) == 1
    assert events[0]["duration_days"] == 7
    assert events[0]["high_frost_days"] == 4
    assert events[0]["min_temperature_c"] == -14.0


def test_max_exactly_zero_is_not_freezing_day(spark):
    days = date_range("2012-02-01", 5)
    maxima = [0.0, -1.0, -1.0, -1.0, -1.0]
    minima = [-12.0, -12.0, -12.0, -12.0, -12.0]
    rows = [(d.isoformat(), mx, mn) for d, mx, mn in zip(days, maxima, minima)]
    # First day breaks any 5-day freezing streak starting there.
    assert collect_dicts(detect_coldwaves(daily_frame(spark, rows))) == []


def test_min_exactly_minus_ten_is_not_high_frost(spark):
    days = date_range("2012-02-01", 5)
    maxima = [-1.0] * 5
    minima = [-10.0, -10.0, -10.0, -12.0, -12.0]  # only 2 high frost
    rows = [(d.isoformat(), mx, mn) for d, mx, mn in zip(days, maxima, minima)]
    assert collect_dicts(detect_coldwaves(daily_frame(spark, rows))) == []


def test_min_below_minus_ten_qualifies_as_high_frost(spark):
    days = date_range("2012-02-01", 5)
    maxima = [-1.0] * 5
    minima = [-10.1, -11.0, -12.0, -5.0, -6.0]
    rows = [(d.isoformat(), mx, mn) for d, mx, mn in zip(days, maxima, minima)]
    events = collect_dicts(detect_coldwaves(daily_frame(spark, rows)))
    assert len(events) == 1
    assert events[0]["high_frost_days"] == 3


def test_missing_day_breaks_coldwave_sequence(spark):
    rows = [
        ("2012-02-01", -1.0, -12.0),
        ("2012-02-02", -2.0, -11.0),
        ("2012-02-03", -1.0, -13.0),
        ("2012-02-04", -3.0, -8.0),
        ("2012-02-05", -1.0, -9.0),
        ("2012-02-06", None, None),
        ("2012-02-07", -1.0, -12.0),
        ("2012-02-08", -2.0, -11.0),
        ("2012-02-09", -1.0, -13.0),
        ("2012-02-10", -3.0, -8.0),
        ("2012-02-11", -1.0, -9.0),
    ]
    events = collect_dicts(detect_coldwaves(daily_frame(spark, rows)))
    assert len(events) == 2


def test_event_min_temperature_and_inclusive_duration(spark):
    rows = [
        ("2012-02-01", -1.0, -8.0),
        ("2012-02-02", -2.0, -16.5),
        ("2012-02-03", -1.0, -12.0),
        ("2012-02-04", -3.0, -11.0),
        ("2012-02-05", -1.0, -9.0),
    ]
    events = collect_dicts(detect_coldwaves(daily_frame(spark, rows)))
    assert events[0]["min_temperature_c"] == -16.5
    assert events[0]["duration_days"] == 5
    assert (
        (events[0]["to_date"] - events[0]["from_date"]).days + 1
        == events[0]["duration_days"]
    )
