"""Offline tests for the pure ingestion logic (no network, no DuckDB)."""
from ingestion.ingest import feature_to_record


SAMPLE_FEATURE = {
    "id": "us7000abcd",
    "properties": {
        "mag": 4.2,
        "place": "10km N of Nowhere",
        "time": 1_700_000_000_000,
        "updated": 1_700_000_500_000,
        "tsunami": 0,
        "type": "earthquake",
        "felt": 12,
        "sig": 271,
    },
    "geometry": {"type": "Point", "coordinates": [-122.5, 38.8, 7.3]},
}


def test_feature_to_record_maps_all_fields():
    rec = feature_to_record(SAMPLE_FEATURE, feed="all_day", ingested_at="2026-01-01T00:00:00+00:00")
    assert rec["id"] == "us7000abcd"
    assert rec["magnitude"] == 4.2
    assert rec["event_time_ms"] == 1_700_000_000_000
    assert rec["longitude"] == -122.5
    assert rec["latitude"] == 38.8
    assert rec["depth_km"] == 7.3
    assert rec["significance"] == 271
    assert rec["source_feed"] == "all_day"
    assert rec["ingested_at"] == "2026-01-01T00:00:00+00:00"


def test_feature_to_record_handles_missing_fields():
    rec = feature_to_record({"id": "x", "properties": {}}, feed="all_hour", ingested_at="t")
    assert rec["id"] == "x"
    assert rec["magnitude"] is None
    assert rec["longitude"] is None
    assert rec["latitude"] is None
    assert rec["depth_km"] is None
    assert rec["source_feed"] == "all_hour"


def test_feature_to_record_partial_coordinates():
    # Some feeds may return fewer than 3 coordinate values.
    rec = feature_to_record(
        {"id": "y", "properties": {"mag": 1.0}, "geometry": {"coordinates": [10.0]}},
        feed="all_day",
        ingested_at="t",
    )
    assert rec["longitude"] == 10.0
    assert rec["latitude"] is None
    assert rec["depth_km"] is None
