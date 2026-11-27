import json
import re
from datetime import date

import pytest
import responses

from common import settings
from common.zones import Zone
from ingestion.open_meteo.client import (
    OpenMeteoClient, OpenMeteoError, build_archive_params, build_forecast_params,
)

ZONE = Zone("CAS", "Casablanca", 33.5731, -7.5898)


def test_archive_params_force_units_and_utc():
    params = build_archive_params(ZONE, date(2024, 1, 1), date(2024, 12, 31))
    assert params["timezone"] == "GMT"
    assert params["wind_speed_unit"] == "kmh"
    assert params["precipitation_unit"] == "mm"
    assert params["hourly"].split(",") == list(settings.HOURLY_VARIABLES)
    assert "models" not in params  # best_match = choix automatique d'Open-Meteo
    assert params["start_date"] == "2024-01-01" and params["end_date"] == "2024-12-31"


def test_explicit_model_is_sent():
    assert build_archive_params(ZONE, date(2024, 1, 1), date(2024, 1, 2), "era5_land")["models"] == "era5_land"


def test_archive_rejects_inverted_period():
    with pytest.raises(ValueError):
        build_archive_params(ZONE, date(2024, 2, 1), date(2024, 1, 1))


def test_forecast_params_have_current_block_and_window():
    params = build_forecast_params(ZONE, past_hours=3, forecast_hours=6)
    assert params["current"] == params["hourly"]
    assert params["past_hours"] == "3" and params["forecast_hours"] == "6"


@responses.activate
def test_get_returns_raw_bytes_and_metadata(archive_json_bytes):
    responses.add(responses.GET, re.compile(re.escape(settings.OPEN_METEO_ARCHIVE_URL) + r".*"),
                  body=archive_json_bytes, status=200, content_type="application/json")
    result = OpenMeteoClient(min_interval_s=0).archive(ZONE, date(2024, 1, 1), date(2024, 1, 2))
    assert result.content == archive_json_bytes          # octets intacts
    assert result.status == 200
    assert "latitude=33.5731" in result.url and "timezone=GMT" in result.url
    assert result.fetched_at_utc.endswith("Z")
    assert result.json()["hourly"]["time"][0] == "2024-01-01T00:00"


@responses.activate
def test_http_400_raises_with_api_reason():
    responses.add(responses.GET, re.compile(".*archive.*"), status=400,
                  body=json.dumps({"error": True, "reason": "Cannot initialize WeatherVariable"}))
    with pytest.raises(OpenMeteoError, match="Cannot initialize") as info:
        OpenMeteoClient(min_interval_s=0).archive(ZONE, date(2024, 1, 1), date(2024, 1, 2))
    assert info.value.status == 400


@responses.activate
def test_error_flag_in_200_body_is_an_error():
    responses.add(responses.GET, re.compile(".*forecast.*"), status=200,
                  body=json.dumps({"error": True, "reason": "boom"}))
    with pytest.raises(OpenMeteoError, match="boom"):
        OpenMeteoClient(min_interval_s=0).forecast(ZONE)
