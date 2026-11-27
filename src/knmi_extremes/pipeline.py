"""End-to-end processing pipeline from Parquet observations to event CSVs."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from knmi_extremes.config import COLDWAVE_COLUMNS, HEATWAVE_COLUMNS, PipelineConfig
from knmi_extremes.daily import daily_temperatures_with_calendar
from knmi_extremes.event_detection import detect_coldwaves, detect_heatwaves
from knmi_extremes.io import (
    format_event_dates,
    read_observations,
    validate_input_path,
    write_coldwaves,
    write_heatwaves,
)
from knmi_extremes.normalization import normalize_observations


def create_spark_session(app_name: str = "knmi-extremes") -> SparkSession:
    """Create a local Spark session suitable for single-node execution."""
    import os
    import time

    # Keep Python naive datetimes aligned with spark.sql.session.timeZone=UTC.
    os.environ.setdefault("TZ", "UTC")
    if hasattr(time, "tzset"):
        time.tzset()

    return (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.driver.host", "127.0.0.1")
        .getOrCreate()
    )


def prepare_daily_temperatures(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    """Read, normalize, and aggregate observations into a complete daily series."""
    validate_input_path(config.input_path)
    raw = read_observations(spark, config.input_path)
    observations = normalize_observations(raw, config)
    return daily_temperatures_with_calendar(
        spark,
        observations,
        config.period_start,
        config.period_end,
    )


def run_pipeline(spark: SparkSession, config: PipelineConfig) -> tuple[Path, Path]:
    """
    Execute the full heatwave/coldwave pipeline and write both CSV outputs.

    Returns the paths of the written heatwaves.csv and coldwaves.csv files.
    """
    output_dir = Path(config.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)

    daily = prepare_daily_temperatures(spark, config)

    heatwaves = detect_heatwaves(daily)
    coldwaves = detect_coldwaves(daily)

    heatwaves_out = format_event_dates(heatwaves, ["from_date", "to_date"]).select(
        *HEATWAVE_COLUMNS
    )
    coldwaves_out = format_event_dates(coldwaves, ["from_date", "to_date"]).select(
        *COLDWAVE_COLUMNS
    )

    # Round temperatures for stable CSV presentation without changing thresholds.
    heatwaves_out = heatwaves_out.withColumn(
        "max_temperature_c",
        F.col("max_temperature_c").cast("double"),
    )
    coldwaves_out = coldwaves_out.withColumn(
        "min_temperature_c",
        F.col("min_temperature_c").cast("double"),
    )

    heatwaves_path = write_heatwaves(heatwaves_out, output_dir)
    coldwaves_path = write_coldwaves(coldwaves_out, output_dir)
    return heatwaves_path, coldwaves_path
