"""Render the latest ELT results into a PNG for the README.

Reads the built marts from the DuckDB warehouse and produces a two-panel chart:
events by magnitude band and events per day. Requires matplotlib
(see requirements-dev.txt); not part of the pipeline runtime.

    python -m analysis.plot_results
"""
from __future__ import annotations

import os
from pathlib import Path

import duckdb
import matplotlib

matplotlib.use("Agg")  # headless
import matplotlib.pyplot as plt  # noqa: E402

PROJECT_ROOT = Path(__file__).resolve().parents[1]
DB_PATH = os.getenv("DUCKDB_PATH", str(PROJECT_ROOT / "warehouse" / "seismic.duckdb"))
OUT_PATH = PROJECT_ROOT / "assets" / "seismicity.png"

BAND_ORDER = ["micro", "minor", "moderate", "strong"]
BAND_COLORS = ["#9ecae1", "#4292c6", "#f16913", "#cb181d"]


def main() -> None:
    con = duckdb.connect(DB_PATH, read_only=True)
    try:
        bands = dict(
            con.sql("select magnitude_band, count(*) from fct_earthquakes group by 1").fetchall()
        )
        daily = con.sql(
            "select cast(event_date as varchar), event_count "
            "from agg_daily_seismicity order by event_date"
        ).fetchall()
        total = con.sql("select count(*) from fct_earthquakes").fetchone()[0]
    finally:
        con.close()

    band_counts = [bands.get(b, 0) for b in BAND_ORDER]
    dates = [row[0] for row in daily]
    day_counts = [row[1] for row in daily]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11, 4.3))

    ax1.bar(BAND_ORDER, band_counts, color=BAND_COLORS)
    ax1.set_title("Events by magnitude band")
    ax1.set_ylabel("event count")
    for i, v in enumerate(band_counts):
        ax1.text(i, v, str(v), ha="center", va="bottom", fontsize=9)

    ax2.bar(dates, day_counts, color="#4292c6")
    ax2.set_title("Events per day")
    ax2.set_ylabel("event count")
    ax2.tick_params(axis="x", rotation=30)

    fig.suptitle(f"USGS seismicity — latest ELT run ({total} events)", fontsize=13)
    fig.tight_layout(rect=(0, 0, 1, 0.96))

    OUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    fig.savefig(OUT_PATH, dpi=130)
    print(f"Wrote {OUT_PATH}")


if __name__ == "__main__":
    main()
