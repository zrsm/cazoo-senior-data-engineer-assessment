"""Helpers for building synthetic daily and observation DataFrames."""

from __future__ import annotations

from datetime import date, datetime, timedelta
from typing import Iterable, Sequence

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T


def date_range(start: str, days: int) -> list[date]:
    start_date = date.fromisoformat(start)
    return [start_date + timedelta(days=offset) for offset in range(days)]


def daily_frame(
    spark: SparkSession,
    rows: Sequence[tuple[str, float | None, float | None]],
) -> DataFrame:
    """
    Build a daily temperature DataFrame.

    Each row is (observation_date ISO string, daily_max, daily_min).
    """
    schema = T.StructType(
        [
            T.StructField("observation_date", T.DateType(), False),
            T.StructField("daily_max_temperature_c", T.DoubleType(), True),
            T.StructField("daily_min_temperature_c", T.DoubleType(), True),
        ]
    )
    data = [
        (
            date.fromisoformat(observation_date),
            None if daily_max is None else float(daily_max),
            None if daily_min is None else float(daily_min),
        )
        for observation_date, daily_max, daily_min in rows
    ]
    return spark.createDataFrame(data, schema=schema)


def observations_frame(
    spark: SparkSession,
    rows: Iterable[tuple[str, float | None]],
    temperature_as_string: bool = False,
) -> DataFrame:
    """
    Build raw-like observations with local/naive timestamps.

    Each row is (timestamp ISO string, temperature).
    """
    if temperature_as_string:
        schema = T.StructType(
            [
                T.StructField("DTG", T.TimestampType(), False),
                T.StructField("T_DRYB_10", T.StringType(), True),
                T.StructField("LOCATION", T.StringType(), False),
            ]
        )
        data = [
            (
                datetime.fromisoformat(ts),
                None if temp is None else str(temp),
                "260_T_a",
            )
            for ts, temp in rows
        ]
    else:
        schema = T.StructType(
            [
                T.StructField("DTG", T.TimestampType(), False),
                T.StructField("T_DRYB_10", T.DoubleType(), True),
                T.StructField("LOCATION", T.StringType(), False),
            ]
        )
        data = [
            (
                datetime.fromisoformat(ts),
                None if temp is None else float(temp),
                "260_T_a",
            )
            for ts, temp in rows
        ]
    return spark.createDataFrame(data, schema=schema)


def collect_dicts(df: DataFrame) -> list[dict]:
    return [row.asDict(recursive=True) for row in df.collect()]
