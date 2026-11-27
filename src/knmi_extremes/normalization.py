"""Normalize raw KNMI observations into typed temperature readings and local dates."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType

from knmi_extremes.config import PipelineConfig
from knmi_extremes.io import require_columns


def _temperature_to_celsius(column_name: str, unit: str):
    """Return a Spark expression that yields Celsius from the configured source unit."""
    raw = F.col(column_name).cast(DoubleType())
    normalized = unit.strip().lower()
    if normalized in {"celsius", "c", "degc", "°c"}:
        return raw
    if normalized in {"tenths_celsius", "tenths", "0.1c"}:
        # Historical KNMI daily files often store temperatures in tenths of a degree.
        return raw / F.lit(10.0)
    raise ValueError(
        f"Unsupported temperature unit '{unit}'. "
        "Use 'celsius' or 'tenths_celsius'."
    )


def normalize_observations(df: DataFrame, config: PipelineConfig) -> DataFrame:
    """
    Select and clean the columns required for daily aggregation.

    - Filters to the configured station when a station column is present.
    - Interprets timestamps according to config.timestamp_timezone.
    - Derives the observation calendar date in config.local_timezone when the
      source timestamps are UTC (or another non-local zone).
    - Converts temperatures to Celsius and drops null / NaN readings.
    - Restricts rows to the inclusive business period by local calendar date.
    """
    required = [config.timestamp_column, config.temperature_column]
    if config.station_column:
        required.append(config.station_column)
    require_columns(df, required)

    observations = df
    if config.station_column and config.station_id:
        observations = observations.filter(
            F.col(config.station_column) == F.lit(config.station_id)
        )

    ts = F.col(config.timestamp_column)
    source_tz = config.timestamp_timezone.strip().upper()
    local_tz = config.local_timezone

    if source_tz in {"LOCAL", "NAIVE_LOCAL", "NONE", ""}:
        # Already local wall time (or intentionally timezone-naive local).
        # Use the calendar date of the stored timestamp without shifting zones.
        observation_ts = ts
        observation_date = F.to_date(ts)
    elif source_tz == "UTC":
        # Parquet DTG values are UTC instants; map to Dutch local calendar dates.
        observation_ts = F.from_utc_timestamp(ts, local_tz)
        observation_date = F.to_date(observation_ts)
    else:
        # Interpret the naive timestamp in the declared source zone, then convert.
        observation_ts = F.from_utc_timestamp(
            F.to_utc_timestamp(ts, config.timestamp_timezone),
            local_tz,
        )
        observation_date = F.to_date(observation_ts)

    temp_col = F.col(config.temperature_column)
    # If the source column is a string, treat blank / whitespace-only values as missing.
    if dict(observations.dtypes).get(config.temperature_column) == "string":
        trimmed = F.trim(temp_col)
        observations = observations.withColumn(
            config.temperature_column,
            F.when(trimmed.isNull() | (trimmed == ""), F.lit(None)).otherwise(trimmed),
        )

    temperature_c = _temperature_to_celsius(config.temperature_column, config.temperature_unit)

    cleaned = (
        observations.select(
            observation_ts.alias("observation_ts"),
            observation_date.alias("observation_date"),
            temperature_c.alias("temperature_c"),
        )
        .filter(F.col("temperature_c").isNotNull())
        .filter(~F.isnan(F.col("temperature_c")))
        .filter(
            (F.col("observation_date") >= F.lit(config.period_start).cast("date"))
            & (F.col("observation_date") <= F.lit(config.period_end).cast("date"))
        )
    )
    return cleaned
