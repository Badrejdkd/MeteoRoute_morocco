"""Fixtures communes : MinIO simulé (moto), Spark local, réponses Open-Meteo d'exemple.

Lancer :  python -m pytest tests -q
Dans Docker : docker compose run --rm ingestion python3 -m pytest tests -q -p no:cacheprovider
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

FAKE_ENDPOINT = "http://minio-test:9000"


@pytest.fixture
def s3(monkeypatch):
    """Bucket `bronze` dans un MinIO simulé en mémoire."""
    moto = pytest.importorskip("moto")
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "test")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "test")
    monkeypatch.setenv("AWS_DEFAULT_REGION", "us-east-1")
    monkeypatch.setenv("S3_ENDPOINT", FAKE_ENDPOINT)
    monkeypatch.setenv("MOTO_S3_CUSTOM_ENDPOINTS", FAKE_ENDPOINT)
    monkeypatch.setenv("BRONZE_BUCKET", "bronze")
    from common import storage

    storage._client.cache_clear()
    with moto.mock_aws():
        storage.client().create_bucket(Bucket="bronze")
        yield storage
    storage._client.cache_clear()


def archive_payload(start: str = "2024-01-01", hours: int = 48, lat: float = 33.5,
                    lon: float = -7.6) -> dict:
    """Réponse Open-Meteo archive réaliste (format JSON documenté)."""
    from datetime import datetime, timedelta

    t0 = datetime.fromisoformat(start)
    times = [(t0 + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(hours)]
    return {
        "latitude": lat, "longitude": lon, "generationtime_ms": 1.2,
        "utc_offset_seconds": 0, "timezone": "GMT", "timezone_abbreviation": "GMT",
        "elevation": 52.0,
        "hourly_units": {"time": "iso8601", "temperature_2m": "°C",
                         "relative_humidity_2m": "%", "precipitation": "mm",
                         "weather_code": "wmo code", "wind_speed_10m": "km/h",
                         "wind_gusts_10m": "km/h"},
        "hourly": {
            "time": times,
            "temperature_2m": [15.0 + (i % 24) / 4 for i in range(hours)],
            "relative_humidity_2m": [70 + (i % 10) for i in range(hours)],
            "precipitation": [round((i % 7) * 0.3, 1) for i in range(hours)],
            "weather_code": [61 if i % 7 else 3 for i in range(hours)],
            "wind_speed_10m": [12.0 + i % 5 for i in range(hours)],
            "wind_gusts_10m": [25.0 + i % 9 for i in range(hours)],
        },
    }


@pytest.fixture
def archive_json_bytes():
    return json.dumps(archive_payload()).encode("utf-8")


@pytest.fixture(scope="session")
def spark():
    pytest.importorskip("pyspark")
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    session = (SparkSession.builder.master("local[2]").appName("tests")
               .config("spark.sql.session.timeZone", "UTC")
               .config("spark.sql.shuffle.partitions", "2")
               .config("spark.ui.enabled", "false")
               .config("spark.sql.mapKeyDedupPolicy", "LAST_WIN")
               .getOrCreate())
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
