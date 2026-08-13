"""Prefect flow: ingest USGS data, then run and test dbt models.

Run the whole pipeline locally (no server needed):
    python -m orchestration.flow --feed all_day

Or serve it on a schedule:
    python -m orchestration.flow --serve
"""
from __future__ import annotations

import argparse
import os
import subprocess
import sys
from pathlib import Path
from typing import Dict, List

from prefect import flow, get_run_logger, task

from ingestion.ingest import run as run_ingest, warehouse_path

PROJECT_ROOT = Path(__file__).resolve().parents[1]
TRANSFORM_DIR = PROJECT_ROOT / "transform"

# Invoke dbt through the current interpreter so it resolves inside the venv
# regardless of PATH (portable across Windows/macOS/Linux).
DBT_CMD = [sys.executable, "-m", "dbt.cli.main"]


def _dbt_env() -> Dict[str, str]:
    """Environment for dbt subprocesses: absolute warehouse path + profiles dir."""
    env = os.environ.copy()
    env["DUCKDB_PATH"] = str(warehouse_path())
    env["DBT_PROFILES_DIR"] = str(TRANSFORM_DIR)
    return env


def _run_dbt(args: List[str]) -> None:
    logger = get_run_logger()
    command = DBT_CMD + args
    logger.info("Running: dbt %s (cwd=%s)", " ".join(args), TRANSFORM_DIR)
    result = subprocess.run(
        command,
        cwd=str(TRANSFORM_DIR),
        env=_dbt_env(),
        capture_output=True,
        text=True,
    )
    logger.info(result.stdout)
    if result.returncode != 0:
        logger.error(result.stderr or result.stdout)
        raise RuntimeError(f"dbt {' '.join(args)} failed (exit {result.returncode})")


@task(retries=2, retry_delay_seconds=10)
def ingest_task(feed: str) -> Dict:
    return run_ingest(feed)


@task
def dbt_run_task() -> None:
    _run_dbt(["run"])


@task
def dbt_test_task() -> None:
    _run_dbt(["test"])


@flow(name="seismic-elt")
def seismic_pipeline(feed: str = "all_day") -> Dict:
    """Extract USGS data, load to DuckDB, transform + test with dbt."""
    summary = ingest_task(feed)
    dbt_run_task()
    dbt_test_task()
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Run the seismic ELT pipeline.")
    parser.add_argument("--feed", default=os.getenv("USGS_FEED", "all_day"))
    parser.add_argument(
        "--serve",
        action="store_true",
        help="Serve the flow on a daily schedule instead of running once.",
    )
    args = parser.parse_args()

    if args.serve:
        seismic_pipeline.serve(name="seismic-daily", cron="0 6 * * *")
    else:
        seismic_pipeline(feed=args.feed)
