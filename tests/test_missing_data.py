"""Missing-data handling and calendar-gap tests."""

from __future__ import annotations

import math

from pyspark.sql import types as T
from tests.helpers import collect_dicts, daily_frame, observations_frame

from knmi_extremes.config import PipelineConfig
from knmi_extremes.daily import daily_temperatures_with_calendar
from knmi_extremes.event_detection import detect_coldwaves, detect_heatwaves
from knmi_extremes.normalization import normalize_observations


def test_null_temperatures_are_excluded(spark):
    rows = [
        ("2020-07-01 10:00:00", 28.0),
        ("2020-07-01 12:00:00", None),
        ("2020-07-01 14:00:00", 31.0),
    ]
    raw = observations_frame(spark, rows)
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-01",
    )
    normalized = normalize_observations(raw, config)
    temps = [row.temperature_c for row in normalized.collect()]
    assert temps == [28.0, 31.0]


def test_nan_temperatures_are_excluded(spark):
    schema = T.StructType(
        [
            T.StructField("DTG", T.TimestampType(), False),
            T.StructField("T_DRYB_10", T.DoubleType(), True),
            T.StructField("LOCATION", T.StringType(), False),
        ]
    )
    from datetime import datetime

    raw = spark.createDataFrame(
        [
            (datetime(2020, 7, 1, 10, 0), float("nan"), "260_T_a"),
            (datetime(2020, 7, 1, 12, 0), 30.0, "260_T_a"),
        ],
        schema=schema,
    )
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-01",
    )
    normalized = normalize_observations(raw, config)
    temps = [row.temperature_c for row in normalized.collect()]
    assert temps == [30.0]
    assert not any(math.isnan(t) for t in temps)


def test_empty_string_temperatures_are_excluded(spark):
    from datetime import datetime

    schema = T.StructType(
        [
            T.StructField("DTG", T.TimestampType(), False),
            T.StructField("T_DRYB_10", T.StringType(), True),
            T.StructField("LOCATION", T.StringType(), False),
        ]
    )
    raw = spark.createDataFrame(
        [
            (datetime(2020, 7, 1, 10, 0), "", "260_T_a"),
            (datetime(2020, 7, 1, 11, 0), "   ", "260_T_a"),
            (datetime(2020, 7, 1, 12, 0), "29.5", "260_T_a"),
        ],
        schema=schema,
    )
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-01",
    )
    # Cast of blank strings yields null; those rows are dropped.
    normalized = normalize_observations(raw, config)
    temps = [row.temperature_c for row in normalized.collect()]
    assert temps == [29.5]


def test_day_with_no_valid_observations_has_null_daily_values(spark):
    rows = [
        ("2020-07-01 10:00:00", 26.0),
        ("2020-07-03 10:00:00", 27.0),
    ]
    raw = observations_frame(spark, rows)
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-03",
    )
    observations = normalize_observations(raw, config)
    daily = daily_temperatures_with_calendar(
        spark, observations, config.period_start, config.period_end
    )
    by_date = {row.observation_date.isoformat(): row for row in daily.collect()}
    assert by_date["2020-07-02"].daily_max_temperature_c is None
    assert by_date["2020-07-02"].daily_min_temperature_c is None


def test_partial_daily_coverage_uses_available_readings(spark):
    rows = [
        ("2020-07-01 06:00:00", 20.0),
        ("2020-07-01 15:00:00", 28.0),
    ]
    raw = observations_frame(spark, rows)
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-01",
    )
    observations = normalize_observations(raw, config)
    daily = daily_temperatures_with_calendar(
        spark, observations, config.period_start, config.period_end
    )
    row = daily.collect()[0]
    assert row.daily_max_temperature_c == 28.0
    assert row.daily_min_temperature_c == 20.0


def test_missing_calendar_dates_break_heatwave_streak(spark):
    # Qualifying days on both sides of a missing calendar day must not merge.
    rows = [
        ("2020-07-01", 30.0, 18.0),
        ("2020-07-02", 31.0, 18.0),
        ("2020-07-03", 32.0, 18.0),
        ("2020-07-04", 30.0, 18.0),
        ("2020-07-05", 29.0, 18.0),
        ("2020-07-06", None, None),
        ("2020-07-07", 30.0, 18.0),
        ("2020-07-08", 31.0, 18.0),
        ("2020-07-09", 32.0, 18.0),
        ("2020-07-10", 30.0, 18.0),
        ("2020-07-11", 29.0, 18.0),
    ]
    events = collect_dicts(detect_heatwaves(daily_frame(spark, rows)))
    assert len(events) == 2


def test_missing_data_at_beginning_and_end(spark):
    rows = [
        ("2020-07-01", None, None),
        ("2020-07-02", 30.0, 18.0),
        ("2020-07-03", 31.0, 18.0),
        ("2020-07-04", 32.0, 18.0),
        ("2020-07-05", 30.0, 18.0),
        ("2020-07-06", 29.0, 18.0),
        ("2020-07-07", None, None),
    ]
    events = collect_dicts(detect_heatwaves(daily_frame(spark, rows)))
    assert len(events) == 1
    assert events[0]["from_date"].isoformat() == "2020-07-02"
    assert events[0]["to_date"].isoformat() == "2020-07-06"


def test_null_days_do_not_join_separate_coldwave_sequences(spark):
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
    assert events[0]["to_date"].isoformat() == "2012-02-05"
    assert events[1]["from_date"].isoformat() == "2012-02-07"
