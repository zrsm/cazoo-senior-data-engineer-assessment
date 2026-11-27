"""Daily aggregation, unit conversion, filtering, and ordering tests."""

from __future__ import annotations

from datetime import datetime

from pyspark.sql import types as T
from tests.helpers import observations_frame

from knmi_extremes.config import PipelineConfig
from knmi_extremes.daily import aggregate_daily_temperatures, daily_temperatures_with_calendar
from knmi_extremes.normalization import normalize_observations


def test_daily_max_and_min_aggregation(spark):
    rows = [
        ("2020-07-01 01:00:00", 18.0),
        ("2020-07-01 13:00:00", 27.5),
        ("2020-07-01 21:00:00", 20.0),
        ("2020-07-02 05:00:00", 15.0),
        ("2020-07-02 15:00:00", 22.0),
    ]
    raw = observations_frame(spark, rows)
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-02",
    )
    observations = normalize_observations(raw, config)
    daily = aggregate_daily_temperatures(observations).orderBy("observation_date").collect()
    assert daily[0].daily_max_temperature_c == 27.5
    assert daily[0].daily_min_temperature_c == 18.0
    assert daily[1].daily_max_temperature_c == 22.0
    assert daily[1].daily_min_temperature_c == 15.0


def test_celsius_passthrough(spark):
    rows = [("2020-07-01 12:00:00", 21.3)]
    raw = observations_frame(spark, rows)
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        temperature_unit="celsius",
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-01",
    )
    temps = [r.temperature_c for r in normalize_observations(raw, config).collect()]
    assert temps == [21.3]


def test_tenths_celsius_conversion(spark):
    rows = [("2020-07-01 12:00:00", 213.0)]  # 21.3°C in tenths
    raw = observations_frame(spark, rows)
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        temperature_unit="tenths_celsius",
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-01",
    )
    temps = [r.temperature_c for r in normalize_observations(raw, config).collect()]
    assert temps == [21.3]


def test_date_filtering_is_inclusive(spark):
    rows = [
        ("2020-06-30 23:00:00", 20.0),
        ("2020-07-01 00:00:00", 21.0),
        ("2020-07-02 12:00:00", 22.0),
        ("2020-07-03 00:00:00", 23.0),
    ]
    raw = observations_frame(spark, rows)
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-02",
    )
    dates = sorted(
        r.observation_date.isoformat()
        for r in normalize_observations(raw, config).collect()
    )
    assert dates == ["2020-07-01", "2020-07-02"]


def test_duplicate_observations_are_aggregated(spark):
    rows = [
        ("2020-07-01 10:00:00", 25.0),
        ("2020-07-01 10:00:00", 26.0),  # duplicate timestamp, hotter
        ("2020-07-01 18:00:00", 19.0),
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
    daily = aggregate_daily_temperatures(observations).collect()[0]
    assert daily.daily_max_temperature_c == 26.0
    assert daily.daily_min_temperature_c == 19.0


def test_unordered_input_rows(spark):
    rows = [
        ("2020-07-02 15:00:00", 22.0),
        ("2020-07-01 13:00:00", 27.0),
        ("2020-07-01 01:00:00", 18.0),
        ("2020-07-02 05:00:00", 15.0),
    ]
    raw = observations_frame(spark, rows)
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-02",
    )
    observations = normalize_observations(raw, config)
    daily = (
        daily_temperatures_with_calendar(
            spark, observations, config.period_start, config.period_end
        )
        .orderBy("observation_date")
        .collect()
    )
    assert [r.observation_date.isoformat() for r in daily] == [
        "2020-07-01",
        "2020-07-02",
    ]
    assert daily[0].daily_max_temperature_c == 27.0
    assert daily[1].daily_min_temperature_c == 15.0


def test_utc_timestamp_converted_to_amsterdam_date(spark):
    # 2020-07-01 22:30 UTC → 2020-07-02 00:30 Europe/Amsterdam (CEST, UTC+2)
    schema = T.StructType(
        [
            T.StructField("DTG", T.TimestampType(), False),
            T.StructField("T_DRYB_10", T.DoubleType(), True),
            T.StructField("LOCATION", T.StringType(), False),
        ]
    )
    raw = spark.createDataFrame(
        [(datetime(2020, 7, 1, 22, 30), 18.0, "260_T_a")],
        schema=schema,
    )
    config = PipelineConfig(
        input_path="unused.parquet",
        output_dir="/tmp",
        timestamp_timezone="UTC",
        local_timezone="Europe/Amsterdam",
        period_start="2020-07-01",
        period_end="2020-07-02",
    )
    dates = [r.observation_date.isoformat() for r in normalize_observations(raw, config).collect()]
    assert dates == ["2020-07-02"]
