# KNMI Heatwave and Coldwave Detection (De Bilt)

PySpark application that detects **heatwaves** and **coldwaves** at KNMI station De Bilt from 10-minute automatic weather observations stored in `knmi.parquet`.

Business window (inclusive): **2003-04-01** through **2025-03-01**.

Outputs:

- `heatwaves.csv`
- `coldwaves.csv`

---

## Project overview

The source file contains ~1.15 million 10-minute readings. Event definitions operate on **daily** maximum and minimum temperatures, so the pipeline:

1. Reads the Parquet file with PySpark
2. Normalizes timestamps and temperatures
3. Aggregates to daily max/min
4. Left-joins onto a complete calendar
5. Detects maximal consecutive qualifying day sequences
6. Applies duration and secondary-day thresholds
7. Writes two CSV files

PySpark is used so aggregation and windowed event detection stay in the DataFrame engine (no driver-side scan of the raw series), which mirrors how this job would run on a larger cluster later.

---

## Business definitions

### Heatwave

A maximal consecutive period of:

| Rule | Condition |
|---|---|
| Summer day | daily maximum temperature **>= 25.0°C** |
| Tropical day | daily maximum temperature **>= 30.0°C** |
| Minimum duration | **>= 5** consecutive summer days |
| Minimum tropical days | **>= 3** tropical days inside that period |

Output columns: `from_date,to_date,duration_days,tropical_days,max_temperature_c`

### Coldwave

A maximal consecutive period of:

| Rule | Condition |
|---|---|
| Freezing day | daily maximum temperature **< 0.0°C** |
| High frost day | daily minimum temperature **< -10.0°C** |
| Minimum duration | **>= 5** consecutive freezing days |
| Minimum high frost days | **>= 3** high frost days inside that period |

Output columns: `from_date,to_date,duration_days,high_frost_days,min_temperature_c`

Events are **maximal** sequences: one continuous 7-day qualifying stretch yields one 7-day event, not overlapping 5-day windows.

Dates are ISO `YYYY-MM-DD`. Temperatures are Celsius. Empty result sets still produce header-only CSV files. Rows are sorted by `from_date`.

---

## Dataset

| Property | Value observed in `knmi.parquet` |
|---|---|
| Format | Apache Parquet (~25 MB) |
| Rows | 1,150,992 |
| Station | De Bilt (`LOCATION = 260_T_a`) |
| Identifier | `260_T_a` (dataset/station code in `LOCATION`) |
| Timestamp column | `DTG` (`timestamp`) |
| Temperature column | `T_DRYB_10` (dry-bulb, °C) |
| Frequency | 10-minute observations |
| Observed range | 2003-04-01 00:10 through 2025-03-01 00:00 |
| Quality | Unvalidated; null temperatures and calendar gaps exist |

Place the file at the repository root (or pass another path via `--input`):

```text
./knmi.parquet
```

The dataset is **not** committed to Git (see `.gitignore`).

---

## Architecture

```text
knmi.parquet
    → read_observations
    → normalize_observations   (station filter, timezone, °C, drop null/NaN)
    → daily aggregation        (MAX / MIN per local calendar day)
    → complete calendar left join
    → detect_heatwaves / detect_coldwaves  (windowed streaks + thresholds)
    → heatwaves.csv / coldwaves.csv
```

Package layout:

```text
src/knmi_extremes/
  cli.py              CLI entry point
  config.py           Defaults and thresholds
  normalization.py    Timestamp / temperature cleaning
  daily.py            Daily aggregates + calendar
  event_detection.py  Heatwave / coldwave logic
  io.py               Parquet read + CSV write helpers
  pipeline.py         Orchestration + Spark session
```

---

## Technical assumptions

### Timestamps

`DTG` is timezone-naive and **continuous across Dutch DST transitions** (no missing/duplicated local 02:00 hour). That matches UTC storage. The application therefore:

- treats source timestamps as **UTC** by default
- derives the observation **calendar date in `Europe/Amsterdam`**

Override with `--timestamp-timezone LOCAL` if a future extract is already local wall time.

### Temperature units

`T_DRYB_10` ranges approximately from **-18.8 to 37.3**, so values are already **Celsius**. Default unit is `celsius`.

If a future extract uses tenths of a degree (common in older KNMI daily files), pass `--temperature-unit tenths_celsius`.

### Missing values

- Null and NaN temperatures are dropped before aggregation
- Blank / whitespace string temperatures are treated as missing
- No imputation, interpolation, zero-filling, or arbitrary outlier removal
- No minimum intra-day observation-count threshold

### Days with no observations

A complete calendar covers every date from 2003-04-01 through 2025-03-01. Days without valid readings keep null daily max/min and **break** consecutive sequences.

### Partial daily observations

If only some 10-minute slots exist, daily max/min are computed from the available valid readings. That can underestimate the true daily maximum or overestimate the true daily minimum. This limitation is accepted rather than inventing coverage rules that are not in the business definition.

### Event grouping

Streak IDs are assigned with lag + cumulative sum over a date-ordered window. Qualification filters run after aggregating each maximal streak.

---

## Prerequisites (local)

- Python 3.9+ (3.11 recommended)
- Java 17 (`JAVA_HOME` set)
- `pip`

---

## Quickstart

```bash
git clone <repository-url>
cd cazoo

python -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

# Place the dataset at ./knmi.parquet (already present in this workspace)

export JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64   # adjust for your OS
python -m knmi_extremes --input ./knmi.parquet --output-dir ./output
```

Results:

```text
output/heatwaves.csv
output/coldwaves.csv
```

---

## Docker usage

```bash
docker build -t knmi-extremes .

mkdir -p output
docker run --rm \
  -v "$PWD:/data:ro" \
  -v "$PWD/output:/output" \
  knmi-extremes \
  --input /data/knmi.parquet \
  --output-dir /output
```

The image includes a compatible JRE and PySpark. The entrypoint drops to a non-root user after ensuring `/output` is writable.

---

## Testing

```bash
pytest -q
ruff check src tests
```

Tests use **synthetic** Spark DataFrames only. They do not require `knmi.parquet`.

---

## CI

GitHub Actions (`.github/workflows/ci.yml`) runs on pushes and pull requests to `main`:

1. Java 17 + Python 3.11 setup
2. Editable install with dev extras
3. Ruff lint
4. Pytest
5. Docker image build

CI never downloads or depends on the 25 MB source Parquet file.

---

## Possible production improvements

Implemented today: local/batch PySpark job, deterministic CSV outputs, synthetic tests, Docker, CI.

Not implemented (realistic next steps):

- Stronger source quality flags / sensor status checks
- Daily completeness metrics (without changing event definitions)
- Automated schema-drift detection on KNMI extracts
- Data lineage, metrics, and alerting
- Incremental processing of new 10-minute files
- Persisting daily aggregates (e.g. Delta Lake)
- Cloud object storage inputs/outputs
- Databricks Jobs schedule with cluster autoscaling
- Partitioning by station/date for multi-station archives

On Databricks, the same modules can read/write cloud paths; keep daily aggregation and windowed streak detection in Spark, and schedule the CLI (or a thin notebook wrapper) as a job.
