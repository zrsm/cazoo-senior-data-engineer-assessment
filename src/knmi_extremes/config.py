"""Shared configuration defaults derived from the inspected KNMI Parquet schema."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Optional

# Inclusive observation window required by the business brief.
PERIOD_START = "2003-04-01"
PERIOD_END = "2025-03-01"

# Columns observed in knmi.parquet (De Bilt / LOCATION=260_T_a).
DEFAULT_TIMESTAMP_COLUMN = "DTG"
DEFAULT_TEMPERATURE_COLUMN = "T_DRYB_10"
DEFAULT_STATION_COLUMN = "LOCATION"
DEFAULT_STATION_ID = "260_T_a"

# Schema inspection: T_DRYB_10 ranges from about -18.8 to 37.3, so values are Celsius.
DEFAULT_TEMPERATURE_UNIT = "celsius"

# DTG is timezone-naive and continuous across Dutch DST transitions → treat as UTC.
DEFAULT_TIMESTAMP_TIMEZONE = "UTC"
DEFAULT_LOCAL_TIMEZONE = "Europe/Amsterdam"

# Heatwave thresholds (°C).
SUMMER_DAY_MIN_C = 25.0
TROPICAL_DAY_MIN_C = 30.0
HEATWAVE_MIN_DURATION_DAYS = 5
HEATWAVE_MIN_TROPICAL_DAYS = 3

# Coldwave thresholds (°C). Strict inequalities are intentional.
FREEZING_DAY_MAX_C = 0.0
HIGH_FROST_DAY_MAX_C = -10.0
COLDWAVE_MIN_DURATION_DAYS = 5
COLDWAVE_MIN_HIGH_FROST_DAYS = 3

HEATWAVE_COLUMNS = [
    "from_date",
    "to_date",
    "duration_days",
    "tropical_days",
    "max_temperature_c",
]
COLDWAVE_COLUMNS = [
    "from_date",
    "to_date",
    "duration_days",
    "high_frost_days",
    "min_temperature_c",
]


@dataclass(frozen=True)
class PipelineConfig:
    """Runtime options for reading and normalizing the source Parquet file."""

    input_path: str
    output_dir: str
    timestamp_column: str = DEFAULT_TIMESTAMP_COLUMN
    temperature_column: str = DEFAULT_TEMPERATURE_COLUMN
    station_column: Optional[str] = DEFAULT_STATION_COLUMN
    station_id: Optional[str] = DEFAULT_STATION_ID
    temperature_unit: str = DEFAULT_TEMPERATURE_UNIT
    timestamp_timezone: str = DEFAULT_TIMESTAMP_TIMEZONE
    local_timezone: str = DEFAULT_LOCAL_TIMEZONE
    period_start: str = PERIOD_START
    period_end: str = PERIOD_END
