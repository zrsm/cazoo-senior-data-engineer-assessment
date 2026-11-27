"""Command-line entry point for KNMI extremes detection."""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

from knmi_extremes.config import (
    DEFAULT_LOCAL_TIMEZONE,
    DEFAULT_STATION_COLUMN,
    DEFAULT_STATION_ID,
    DEFAULT_TEMPERATURE_COLUMN,
    DEFAULT_TEMPERATURE_UNIT,
    DEFAULT_TIMESTAMP_COLUMN,
    DEFAULT_TIMESTAMP_TIMEZONE,
    PERIOD_END,
    PERIOD_START,
    PipelineConfig,
)
from knmi_extremes.pipeline import create_spark_session, run_pipeline


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="knmi-extremes",
        description=(
            "Detect heatwaves and coldwaves from KNMI De Bilt 10-minute "
            "temperature observations."
        ),
    )
    parser.add_argument(
        "--input",
        required=True,
        help="Path to the source Parquet file (e.g. knmi.parquet).",
    )
    parser.add_argument(
        "--output-dir",
        required=True,
        help="Directory where heatwaves.csv and coldwaves.csv will be written.",
    )
    parser.add_argument(
        "--timestamp-column",
        default=DEFAULT_TIMESTAMP_COLUMN,
        help=f"Timestamp column name (default: {DEFAULT_TIMESTAMP_COLUMN}).",
    )
    parser.add_argument(
        "--temperature-column",
        default=DEFAULT_TEMPERATURE_COLUMN,
        help=f"Temperature column name (default: {DEFAULT_TEMPERATURE_COLUMN}).",
    )
    parser.add_argument(
        "--station-column",
        default=DEFAULT_STATION_COLUMN,
        help=(
            "Station identifier column. Pass an empty string to disable station "
            f"filtering (default: {DEFAULT_STATION_COLUMN})."
        ),
    )
    parser.add_argument(
        "--station-id",
        default=DEFAULT_STATION_ID,
        help=f"Station value to keep (default: {DEFAULT_STATION_ID}).",
    )
    parser.add_argument(
        "--temperature-unit",
        default=DEFAULT_TEMPERATURE_UNIT,
        choices=["celsius", "tenths_celsius"],
        help=(
            "Unit of the source temperature column. The inspected knmi.parquet "
            f"file uses Celsius (default: {DEFAULT_TEMPERATURE_UNIT})."
        ),
    )
    parser.add_argument(
        "--timestamp-timezone",
        default=DEFAULT_TIMESTAMP_TIMEZONE,
        help=(
            "Timezone of source timestamps. Use UTC (default) when DTG values are "
            "UTC, or LOCAL when they are already Dutch local wall time."
        ),
    )
    parser.add_argument(
        "--local-timezone",
        default=DEFAULT_LOCAL_TIMEZONE,
        help=f"Timezone used for calendar dates (default: {DEFAULT_LOCAL_TIMEZONE}).",
    )
    parser.add_argument(
        "--period-start",
        default=PERIOD_START,
        help=f"Inclusive start date YYYY-MM-DD (default: {PERIOD_START}).",
    )
    parser.add_argument(
        "--period-end",
        default=PERIOD_END,
        help=f"Inclusive end date YYYY-MM-DD (default: {PERIOD_END}).",
    )
    return parser


def config_from_args(args: argparse.Namespace) -> PipelineConfig:
    station_column = args.station_column.strip() or None
    return PipelineConfig(
        input_path=str(Path(args.input)),
        output_dir=str(Path(args.output_dir)),
        timestamp_column=args.timestamp_column,
        temperature_column=args.temperature_column,
        station_column=station_column,
        station_id=args.station_id if station_column else None,
        temperature_unit=args.temperature_unit,
        timestamp_timezone=args.timestamp_timezone,
        local_timezone=args.local_timezone,
        period_start=args.period_start,
        period_end=args.period_end,
    )


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    config = config_from_args(args)

    spark = create_spark_session()
    try:
        heatwaves_path, coldwaves_path = run_pipeline(spark, config)
    except Exception as exc:  # noqa: BLE001 - CLI boundary converts to exit code
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        spark.stop()

    print(f"Wrote {heatwaves_path}")
    print(f"Wrote {coldwaves_path}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
