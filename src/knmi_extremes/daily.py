"""Daily temperature aggregation and complete calendar construction."""

from __future__ import annotations

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def aggregate_daily_temperatures(observations: DataFrame) -> DataFrame:
    """
    Aggregate valid 10-minute readings into daily max/min temperatures.

    Days with no valid readings are absent from the result; callers should
    left-join onto a complete calendar so those days remain explicit nulls.
    """
    return observations.groupBy("observation_date").agg(
        F.max("temperature_c").alias("daily_max_temperature_c"),
        F.min("temperature_c").alias("daily_min_temperature_c"),
    )


def build_complete_calendar(
    spark: SparkSession,
    period_start: str,
    period_end: str,
) -> DataFrame:
    """Create one row per calendar day in the inclusive business period."""
    return spark.sql(
        f"""
        SELECT explode(
            sequence(
                to_date('{period_start}'),
                to_date('{period_end}'),
                interval 1 day
            )
        ) AS observation_date
        """
    )


def daily_temperatures_with_calendar(
    spark: SparkSession,
    observations: DataFrame,
    period_start: str,
    period_end: str,
) -> DataFrame:
    """
    Left-join daily aggregates onto a complete calendar.

    Missing days keep null daily max/min values and therefore break consecutive
    qualifying sequences during event detection.
    """
    calendar = build_complete_calendar(spark, period_start, period_end)
    daily = aggregate_daily_temperatures(observations)
    return (
        calendar.join(daily, on="observation_date", how="left")
        .orderBy("observation_date")
    )
