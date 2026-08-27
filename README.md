# Seismic ELT Pipeline

![CI](https://github.com/weitingyen168/earthquake-elt/actions/workflows/ci.yml/badge.svg)
![Python](https://img.shields.io/badge/python-3.11-blue.svg)
![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)

An end-to-end **ELT data pipeline** that ingests live earthquake data from the
public USGS feed, loads it into a **DuckDB** warehouse, transforms and tests it
with **dbt**, and orchestrates the whole run with **Prefect** — all locally, no
cloud account or API key required.

## Why this project

It demonstrates the core data-engineering loop that most DE job descriptions ask
for: scheduled ingestion, a raw→staging→marts warehouse model, data-quality
tests, and orchestration with retries — on a real, changing data source.

## Architecture

```mermaid
flowchart LR
    USGS["USGS GeoJSON feed"] -->|extract| ING["ingestion/ingest.py"]
    ING -->|land NDJSON| LAKE["data/raw/*.ndjson"]
    ING -->|load| RAW[("DuckDB: raw_earthquakes")]
    RAW -->|dbt view| STG["stg_earthquakes<br/>(clean + dedupe)"]
    STG -->|dbt table| FCT["fct_earthquakes<br/>(+ magnitude band)"]
    FCT -->|dbt table| AGG["agg_daily_seismicity<br/>(daily rollup)"]
    STG -.->|dbt tests| DQ{{"not_null / unique /<br/>accepted_values"}}
    FCT -.-> DQ
    AGG -.-> DQ
    PF["Prefect flow: seismic-elt"] -.->|orchestrates| ING
    PF -.-> FCT
```

- **Extract + Load** (`ingestion/ingest.py`): pulls a USGS summary feed, lands an
  immutable NDJSON copy in `data/raw/` for lineage/replay, and appends normalized
  records into the append-only `raw_earthquakes` table.
- **Transform** (`transform/`, dbt):
  - `stg_earthquakes` — casts types, converts epoch-ms to timestamps, and keeps
    the latest version of each event (dedupe by `id` on `updated_ms`).
  - `fct_earthquakes` — one row per event, enriched with a magnitude band.
  - `agg_daily_seismicity` — per-day counts, average/max magnitude, strong-quake
    and tsunami counts.
- **Data quality** (dbt tests): `not_null`, `unique`, and `accepted_values`
  across the layers (10 tests).
- **Orchestrate** (`orchestration/flow.py`, Prefect): `ingest → dbt run → dbt
  test` with retries on the ingestion step; runs once or on a cron schedule.

## Quick start

```bash
python -m venv .venv
# Windows:  .venv\Scripts\activate    macOS/Linux:  source .venv/bin/activate
pip install -r requirements.txt

# Run the whole pipeline once (fetches live data):
python -m orchestration.flow --feed all_day
```

Feeds: `all_hour`, `all_day` (default), `all_week`, `all_month`.

### Run steps individually

```bash
# 1. Extract + load
python -m ingestion.ingest --feed all_day

# 2. Transform + test (from the dbt project dir)
cd transform
# Windows PowerShell:
$env:DBT_PROFILES_DIR = (Resolve-Path .).Path
$env:DUCKDB_PATH = (Resolve-Path ..\warehouse\seismic.duckdb).Path
dbt build
```

### Schedule it

```bash
python -m orchestration.flow --serve   # daily at 06:00 via Prefect
```

## Sample output

![Seismicity results](assets/seismicity.png)

Regenerate this chart from the built warehouse:

```bash
pip install -r requirements-dev.txt
python -m analysis.plot_results
```

`agg_daily_seismicity` after one run (numbers vary with live data):

| event_date | event_count | avg_magnitude | max_magnitude | strong_count | tsunami_count |
|-----------:|------------:|--------------:|--------------:|-------------:|--------------:|
| 2026-08-12 | 155         | 1.65          | 6.0           | 1            | 0             |
| 2026-08-13 | 99          | 1.77          | 5.5           | 0            | 0             |

## Tests

```bash
pytest              # offline unit tests for the ingestion logic
cd transform && dbt test   # data-quality tests (needs a built warehouse)
```

Coverage is reported for the `ingestion` package via `pytest-cov` (configured in
`pytest.ini`). The offline unit tests cover the pure record-mapping logic; the
network fetch/load code in `ingestion/ingest.py`, the Prefect `orchestration`
flow, and the `analysis` plotting script require live data, dbt, and a built
warehouse, so they are validated by `dbt parse` in CI and by running the
pipeline rather than by offline unit tests.

## What's kept out of git

`warehouse/*.duckdb`, landed raw data (`data/raw/*`), and dbt artifacts
(`transform/target/`) are gitignored — all regenerable by re-running the
pipeline. Clone, install, and run to reproduce from scratch.

## Project layout

```
ingestion/      extract + load USGS data into the DuckDB raw layer
transform/      dbt project: staging + marts models and data-quality tests
orchestration/  Prefect flow wiring ingest -> dbt run -> dbt test
tests/          offline unit tests
data/raw/        immutable NDJSON landing zone (gitignored)
warehouse/       DuckDB warehouse file (gitignored)
```

## Roadmap

- Incremental dbt models (only process new events) instead of full refresh.
- Great Expectations or Soda for richer data-quality checks and reports.
- Ship marts to a BI layer (Metabase/Superset) or a small Streamlit dashboard.
- Deploy the Prefect flow to a work pool with a managed warehouse.
