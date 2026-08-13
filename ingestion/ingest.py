"""Extract USGS earthquake data and load it into the DuckDB raw layer.

This is the E + L of ELT: we pull the public USGS GeoJSON feed (no API key),
land an immutable NDJSON copy in data/raw/ for lineage/replay, and append the
normalized records into a raw DuckDB table. All typing, deduplication, and
aggregation happens later in dbt (the T).

Run:
    python -m ingestion.ingest --feed all_day
"""
from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Dict, List

import requests

PROJECT_ROOT = Path(__file__).resolve().parents[1]
RAW_DIR = PROJECT_ROOT / "data" / "raw"
DEFAULT_DUCKDB_PATH = PROJECT_ROOT / "warehouse" / "seismic.duckdb"
RAW_TABLE = "raw_earthquakes"

FEED_URL = "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/{feed}.geojson"
VALID_FEEDS = {"all_hour", "all_day", "all_week", "all_month"}

RAW_COLUMNS = [
    "id", "magnitude", "place", "event_time_ms", "updated_ms", "tsunami",
    "event_type", "longitude", "latitude", "depth_km", "felt", "significance",
    "source_feed", "ingested_at",
]


def warehouse_path() -> Path:
    override = os.getenv("DUCKDB_PATH")
    return Path(override) if override else DEFAULT_DUCKDB_PATH


def fetch_feed(feed: str) -> Dict:
    """Download a USGS summary GeoJSON feed."""
    if feed not in VALID_FEEDS:
        raise ValueError(f"Invalid feed {feed!r}; choose one of {sorted(VALID_FEEDS)}")
    resp = requests.get(FEED_URL.format(feed=feed), timeout=60)
    resp.raise_for_status()
    return resp.json()


def feature_to_record(feature: Dict, feed: str, ingested_at: str) -> Dict:
    """Flatten one GeoJSON feature into a flat raw record (pure, testable)."""
    props = feature.get("properties") or {}
    coords = (feature.get("geometry") or {}).get("coordinates") or [None, None, None]
    lon, lat, depth = (coords + [None, None, None])[:3]
    return {
        "id": feature.get("id"),
        "magnitude": props.get("mag"),
        "place": props.get("place"),
        "event_time_ms": props.get("time"),
        "updated_ms": props.get("updated"),
        "tsunami": props.get("tsunami"),
        "event_type": props.get("type"),
        "longitude": lon,
        "latitude": lat,
        "depth_km": depth,
        "felt": props.get("felt"),
        "significance": props.get("sig"),
        "source_feed": feed,
        "ingested_at": ingested_at,
    }


def land_ndjson(records: List[Dict], feed: str, stamp: str) -> Path:
    """Write an immutable NDJSON copy of the batch to the raw landing zone."""
    RAW_DIR.mkdir(parents=True, exist_ok=True)
    out_path = RAW_DIR / f"earthquakes_{feed}_{stamp}.ndjson"
    with out_path.open("w", encoding="utf-8") as fh:
        for record in records:
            fh.write(json.dumps(record) + "\n")
    return out_path


def load_to_duckdb(records: List[Dict]) -> int:
    """Append records into the raw DuckDB table, creating it if needed."""
    import duckdb

    path = warehouse_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    try:
        con.execute(
            f"""
            CREATE TABLE IF NOT EXISTS {RAW_TABLE} (
                id VARCHAR, magnitude DOUBLE, place VARCHAR,
                event_time_ms BIGINT, updated_ms BIGINT, tsunami INTEGER,
                event_type VARCHAR, longitude DOUBLE, latitude DOUBLE,
                depth_km DOUBLE, felt INTEGER, significance INTEGER,
                source_feed VARCHAR, ingested_at TIMESTAMP
            )
            """
        )
        rows = [[rec[col] for col in RAW_COLUMNS] for rec in records]
        placeholders = ", ".join(["?"] * len(RAW_COLUMNS))
        con.executemany(f"INSERT INTO {RAW_TABLE} VALUES ({placeholders})", rows)
        con.commit()
        return len(rows)
    finally:
        con.close()


def run(feed: str = "all_day") -> Dict:
    """Full ingestion: fetch -> land NDJSON -> load into DuckDB raw table."""
    ingested_at = datetime.now(timezone.utc).isoformat()
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    payload = fetch_feed(feed)
    features = payload.get("features", [])
    records = [feature_to_record(f, feed, ingested_at) for f in features]

    landed = land_ndjson(records, feed, stamp)
    loaded = load_to_duckdb(records)

    summary = {
        "feed": feed,
        "fetched": len(features),
        "loaded": loaded,
        "landed_file": str(landed),
        "warehouse": str(warehouse_path()),
    }
    print(
        f"Ingested feed={feed}: fetched {len(features)}, loaded {loaded} rows "
        f"into {RAW_TABLE}\n  landing: {landed}\n  warehouse: {warehouse_path()}"
    )
    return summary


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Ingest USGS earthquake data.")
    parser.add_argument("--feed", default=os.getenv("USGS_FEED", "all_day"), choices=sorted(VALID_FEEDS))
    args = parser.parse_args()
    run(args.feed)
