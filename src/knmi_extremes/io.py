"""Parquet input validation and CSV output helpers."""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from knmi_extremes.config import COLDWAVE_COLUMNS, HEATWAVE_COLUMNS


def validate_input_path(path: str) -> Path:
    """Ensure the Parquet input exists before starting Spark work.

    Accepts either a single `.parquet` file or a Spark-style Parquet directory.
    """
    input_path = Path(path)
    if not input_path.exists():
        raise FileNotFoundError(f"Input Parquet path not found: {input_path}")
    if input_path.is_file():
        return input_path.resolve()
    if input_path.is_dir():
        # Spark write.parquet() creates a directory of part files.
        has_parquet = any(input_path.rglob("*.parquet"))
        if not has_parquet:
            raise ValueError(f"Directory does not contain Parquet files: {input_path}")
        return input_path.resolve()
    raise ValueError(f"Input path is neither a file nor a directory: {input_path}")


def read_observations(spark: SparkSession, path: str) -> DataFrame:
    """Read the source Parquet file."""
    return spark.read.parquet(str(path))


def require_columns(df: DataFrame, required: list[str]) -> None:
    """Fail fast when expected source columns are missing."""
    missing = [column for column in required if column not in df.columns]
    if missing:
        available = ", ".join(df.columns)
        raise ValueError(
            f"Missing required column(s): {', '.join(missing)}. "
            f"Available columns: {available}"
        )


def write_events_csv(df: DataFrame, output_path: Path, columns: list[str]) -> None:
    """
    Write a single CSV file with a header.

    Spark writes a directory of part files; we coalesce to one part and rename it
    to the requested filename. Empty DataFrames still produce a header-only CSV.
    """
    output_path = Path(output_path)
    output_path.parent.mkdir(parents=True, exist_ok=True)

    ordered = df.select(*columns)
    tmp_dir = Path(
        tempfile.mkdtemp(prefix=f".{output_path.stem}_", dir=str(output_path.parent))
    )
    try:
        (
            ordered.coalesce(1)
            .write.mode("overwrite")
            .option("header", True)
            .option("emptyValue", "")
            .csv(str(tmp_dir))
        )
        part_files = sorted(tmp_dir.glob("part-*.csv"))
        if not part_files:
            # Extremely defensive: Spark should always write a part file, even when empty.
            with output_path.open("w", encoding="utf-8", newline="") as handle:
                handle.write(",".join(columns) + "\n")
        else:
            if output_path.exists():
                output_path.unlink()
            shutil.move(str(part_files[0]), str(output_path))
    finally:
        shutil.rmtree(tmp_dir, ignore_errors=True)


def write_heatwaves(df: DataFrame, output_dir: str | Path) -> Path:
    path = Path(output_dir) / "heatwaves.csv"
    write_events_csv(df, path, HEATWAVE_COLUMNS)
    return path


def write_coldwaves(df: DataFrame, output_dir: str | Path) -> Path:
    path = Path(output_dir) / "coldwaves.csv"
    write_events_csv(df, path, COLDWAVE_COLUMNS)
    return path


def format_event_dates(df: DataFrame, date_columns: list[str]) -> DataFrame:
    """Format date columns as ISO YYYY-MM-DD strings for CSV output."""
    result = df
    for column in date_columns:
        result = result.withColumn(column, F.date_format(F.col(column), "yyyy-MM-dd"))
    return result
