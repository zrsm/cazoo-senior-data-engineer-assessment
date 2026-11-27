"""Heatwave and coldwave detection from daily temperatures."""

from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from knmi_extremes.config import (
    COLDWAVE_MIN_DURATION_DAYS,
    COLDWAVE_MIN_HIGH_FROST_DAYS,
    FREEZING_DAY_MAX_C,
    HEATWAVE_MIN_DURATION_DAYS,
    HEATWAVE_MIN_TROPICAL_DAYS,
    HIGH_FROST_DAY_MAX_C,
    SUMMER_DAY_MIN_C,
    TROPICAL_DAY_MIN_C,
)


def _assign_streak_ids(daily: DataFrame, is_qualifying_col: str) -> DataFrame:
    """
    Assign an identifier to each maximal consecutive run of qualifying days.

    A new streak starts when the current day qualifies and the previous day
    does not (or does not exist). Non-qualifying days receive a null streak id.
    """
    ordered = Window.orderBy("observation_date")
    previous_qualifying = F.lag(F.col(is_qualifying_col)).over(ordered)
    new_streak = (
        F.col(is_qualifying_col)
        & (previous_qualifying.isNull() | ~previous_qualifying)
    )
    streak_number = F.sum(new_streak.cast("int")).over(
        ordered.rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return daily.withColumn(
        "streak_id",
        F.when(F.col(is_qualifying_col), streak_number),
    )


def detect_heatwaves(daily: DataFrame) -> DataFrame:
    """
    Detect maximal consecutive summer-day periods that meet heatwave rules.

    Summer day: daily_max >= 25.0°C
    Tropical day: daily_max >= 30.0°C
    Qualifying event: duration >= 5 and tropical_days >= 3
    """
    flagged = daily.withColumn(
        "is_summer_day",
        F.col("daily_max_temperature_c").isNotNull()
        & (F.col("daily_max_temperature_c") >= F.lit(SUMMER_DAY_MIN_C)),
    ).withColumn(
        "is_tropical_day",
        F.col("daily_max_temperature_c").isNotNull()
        & (F.col("daily_max_temperature_c") >= F.lit(TROPICAL_DAY_MIN_C)),
    )

    streaked = _assign_streak_ids(flagged, "is_summer_day")

    events = (
        streaked.filter(F.col("streak_id").isNotNull())
        .groupBy("streak_id")
        .agg(
            F.min("observation_date").alias("from_date"),
            F.max("observation_date").alias("to_date"),
            F.count(F.lit(1)).alias("duration_days"),
            F.sum(F.col("is_tropical_day").cast("int")).alias("tropical_days"),
            F.max("daily_max_temperature_c").alias("max_temperature_c"),
        )
        .filter(F.col("duration_days") >= F.lit(HEATWAVE_MIN_DURATION_DAYS))
        .filter(F.col("tropical_days") >= F.lit(HEATWAVE_MIN_TROPICAL_DAYS))
        .select(
            "from_date",
            "to_date",
            "duration_days",
            "tropical_days",
            "max_temperature_c",
        )
        .orderBy("from_date")
    )
    return events


def detect_coldwaves(daily: DataFrame) -> DataFrame:
    """
    Detect maximal consecutive freezing-day periods that meet coldwave rules.

    Freezing day: daily_max < 0.0°C
    High frost day: daily_min < -10.0°C
    Qualifying event: duration >= 5 and high_frost_days >= 3
    """
    flagged = daily.withColumn(
        "is_freezing_day",
        F.col("daily_max_temperature_c").isNotNull()
        & (F.col("daily_max_temperature_c") < F.lit(FREEZING_DAY_MAX_C)),
    ).withColumn(
        "is_high_frost_day",
        F.col("daily_min_temperature_c").isNotNull()
        & (F.col("daily_min_temperature_c") < F.lit(HIGH_FROST_DAY_MAX_C)),
    )

    streaked = _assign_streak_ids(flagged, "is_freezing_day")

    events = (
        streaked.filter(F.col("streak_id").isNotNull())
        .groupBy("streak_id")
        .agg(
            F.min("observation_date").alias("from_date"),
            F.max("observation_date").alias("to_date"),
            F.count(F.lit(1)).alias("duration_days"),
            F.sum(F.col("is_high_frost_day").cast("int")).alias("high_frost_days"),
            F.min("daily_min_temperature_c").alias("min_temperature_c"),
        )
        .filter(F.col("duration_days") >= F.lit(COLDWAVE_MIN_DURATION_DAYS))
        .filter(F.col("high_frost_days") >= F.lit(COLDWAVE_MIN_HIGH_FROST_DAYS))
        .select(
            "from_date",
            "to_date",
            "duration_days",
            "high_frost_days",
            "min_temperature_c",
        )
        .orderBy("from_date")
    )
    return events
