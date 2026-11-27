"""End-to-end pipeline tests using synthetic Parquet inputs."""

from __future__ import annotations

import csv
from datetime import datetime, timedelta
from pathlib import Path

from knmi_extremes.config import COLDWAVE_COLUMNS, HEATWAVE_COLUMNS, PipelineConfig
from knmi_extremes.pipeline import run_pipeline


def _write_synthetic_parquet(spark, path: Path, rows: list[tuple[datetime, float | None]]) -> None:
    data = [(ts, temp, "260_T_a", "De Bilt") for ts, temp in rows]
    df = spark.createDataFrame(
        data,
        schema="DTG timestamp, T_DRYB_10 double, LOCATION string, NAME string",
    )
    df.write.mode("overwrite").parquet(str(path))


def test_pipeline_writes_empty_csvs_with_headers(spark, tmp_path):
    # Mild temperatures only → no events.
    start = datetime(2020, 5, 1, 0, 0)
    rows = [
        (start + timedelta(minutes=10 * i), 15.0)
        for i in range(6 * 24)  # six mild days
    ]
    input_path = tmp_path / "mild.parquet"
    _write_synthetic_parquet(spark, input_path, rows)

    output_dir = tmp_path / "output"
    config = PipelineConfig(
        input_path=str(input_path),
        output_dir=str(output_dir),
        timestamp_timezone="LOCAL",
        period_start="2020-05-01",
        period_end="2020-05-06",
    )
    heat_path, cold_path = run_pipeline(spark, config)

    assert heat_path.exists()
    assert cold_path.exists()

    with heat_path.open(newline="", encoding="utf-8") as handle:
        reader = csv.reader(handle)
        assert next(reader) == HEATWAVE_COLUMNS
        assert list(reader) == []

    with cold_path.open(newline="", encoding="utf-8") as handle:
        reader = csv.reader(handle)
        assert next(reader) == COLDWAVE_COLUMNS
        assert list(reader) == []


def test_pipeline_detects_heatwave_from_synthetic_parquet(spark, tmp_path):
    # Build five summer days with three tropical days using a few readings/day.
    rows: list[tuple[datetime, float | None]] = []
    daily_maxima = [25.0, 30.0, 31.0, 30.0, 26.0]
    for offset, daily_max in enumerate(daily_maxima):
        day = datetime(2020, 7, 1) + timedelta(days=offset)
        rows.append((day.replace(hour=6), daily_max - 5))
        rows.append((day.replace(hour=15), daily_max))

    input_path = tmp_path / "heat.parquet"
    _write_synthetic_parquet(spark, input_path, rows)
    output_dir = tmp_path / "output"
    config = PipelineConfig(
        input_path=str(input_path),
        output_dir=str(output_dir),
        timestamp_timezone="LOCAL",
        period_start="2020-07-01",
        period_end="2020-07-05",
    )
    heat_path, cold_path = run_pipeline(spark, config)

    with heat_path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        events = list(reader)

    assert len(events) == 1
    assert events[0]["from_date"] == "2020-07-01"
    assert events[0]["to_date"] == "2020-07-05"
    assert events[0]["duration_days"] == "5"
    assert events[0]["tropical_days"] == "3"
    assert float(events[0]["max_temperature_c"]) == 31.0

    with cold_path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        assert list(reader) == []


def test_pipeline_fails_for_missing_input(spark, tmp_path):
    config = PipelineConfig(
        input_path=str(tmp_path / "does-not-exist.parquet"),
        output_dir=str(tmp_path / "output"),
    )
    try:
        run_pipeline(spark, config)
        raised = False
    except FileNotFoundError:
        raised = True
    assert raised
