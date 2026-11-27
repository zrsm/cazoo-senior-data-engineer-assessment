# AI usage

This project was developed with assistance from **Cursor** (Composer agent) in an interactive coding session.

## Where AI assisted

AI assistance was used for:

- Inspecting the existing workspace and proposing a maintainable PySpark package layout
- Drafting implementation code for normalization, daily aggregation, event detection, CLI, and CSV output helpers
- Generating synthetic pytest coverage for heatwave/coldwave thresholds, missing data, and pipeline I/O
- Authoring Docker, GitHub Actions, README, and supporting project metadata
- Iterating on schema assumptions after reading the actual `knmi.parquet` file

## What was verified by the developer / agent runtime

Correctness was not taken on trust from generated snippets alone. Verification included:

1. **Schema inspection of the real Parquet file** (`DTG`, `T_DRYB_10`, `LOCATION=260_T_a`, Celsius range, UTC-like DST behaviour)
2. **Synthetic unit/integration tests** covering threshold operators, maximal streak grouping, calendar gaps, and empty CSV headers
3. **Ruff lint** on `src` and `tests`
4. **End-to-end execution** against `knmi.parquet` when the local Java/PySpark environment allowed it
5. **Manual checks** of output headers, column counts, chronological sorting, and inclusive durations

## Accountability

AI-generated code was reviewed for alignment with the written business rules (especially strict vs inclusive temperature thresholds and maximal-sequence semantics). Final behaviour is defined by the repository tests and the documented assumptions in `README.md`. Any remaining environment-specific gaps (for example, Docker unavailable in a given runner) are called out explicitly in the engineering handover rather than claimed as verified.
