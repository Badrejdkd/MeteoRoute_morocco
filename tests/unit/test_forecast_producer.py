import json
from datetime import datetime, timezone

import pytest

from common import settings
from common.zones import load_zones
from ingestion.open_meteo import forecast_producer as fp
from ingestion.open_meteo.client import FetchResult, OpenMeteoError
from ingestion.open_meteo.kafka_contract import (
    HEADER_KEYS, NIFI_HEADER_REGEX, build_headers, headers_to_dict,
)
from tests.conftest import archive_payload


class FakeFuture:
    def get(self, timeout=None):
        return None


class FakeProducer:
    def __init__(self):
        self.sent = []

    def send(self, topic, key=None, value=None, headers=None):
        self.sent.append({"topic": topic, "key": key, "value": value, "headers": headers})
        return FakeFuture()


# --------------------------------------------------------------------- contrat Kafka
def test_headers_follow_contract_order():
    headers = build_headers(zone_id="CAS", data_type="forecast", fetched_at_utc="2026-11-27T15:00:00Z",
                            collector="nifi", http_status=200)
    assert [k for k, _ in headers] == list(HEADER_KEYS)
    values = headers_to_dict(headers)
    assert values["schema_version"] == "1" and values["http_status"] == "200"
    assert values["request_url"] == ""


def test_headers_reject_unknown_and_missing():
    with pytest.raises(ValueError, match="hors contrat"):
        build_headers(zone_id="CAS", data_type="x", fetched_at_utc="t", collector="c", foo="bar")
    with pytest.raises(ValueError, match="manquants"):
        build_headers(zone_id="CAS", data_type="forecast")


def test_nifi_regex_lists_every_header():
    assert NIFI_HEADER_REGEX.split("|") == list(HEADER_KEYS)


# --------------------------------------------------------------------- live
class FakeClient:
    def forecast(self, zone, past_hours, forecast_hours, model):
        if zone.zone_id == "TNG":
            raise OpenMeteoError("HTTP 503 : indisponible", status=503, url="https://api/x")
        return FetchResult(url="https://api.open-meteo.com/v1/forecast?x", status=200,
                           content=b'{"current": {}}', fetched_at_utc="2026-11-27T15:00:00Z",
                           elapsed_ms=10, retry_count=0)


def test_live_once_publishes_raw_payload_and_routes_errors_to_dlq():
    producer = FakeProducer()
    stats = fp.live_once(load_zones(zone_ids=["CAS", "TNG"]), FakeClient(), producer,
                         "meteo-maroc-live", "meteo-maroc-live-dlq")
    assert stats == {"published": 1, "dlq": 1}
    ok = next(m for m in producer.sent if m["topic"] == "meteo-maroc-live")
    assert ok["key"] == b"CAS" and ok["value"] == b'{"current": {}}'
    assert headers_to_dict(ok["headers"])["collector"] == "python-producer"
    dlq = next(m for m in producer.sent if m["topic"].endswith("-dlq"))
    assert json.loads(dlq["value"])["http_status"] == 503


def test_slots_are_aligned_on_the_clock():
    now = datetime(2026, 11, 27, 15, 10, 0, tzinfo=timezone.utc)
    assert fp.seconds_until_next_slot(30, now) == 20 * 60


# --------------------------------------------------------------------- replay
def test_slice_builds_forecast_like_window():
    archive = archive_payload("2025-01-15", hours=48)
    payload = fp.slice_archive_payload(archive, datetime(2025, 1, 15, 10), 3, 6)
    assert payload["current"]["time"] == "2025-01-15T10:00"
    assert payload["hourly"]["time"][0] == "2025-01-15T07:00"
    assert payload["hourly"]["time"][-1] == "2025-01-15T15:00"
    assert len(payload["hourly"]["precipitation"]) == 9
    assert payload["current"]["wind_gusts_10m"] == archive["hourly"]["wind_gusts_10m"][10]
    assert payload["replay"]["replayed_valid_time"] == "2025-01-15T10:00"


def test_slice_at_beginning_of_series_is_truncated():
    payload = fp.slice_archive_payload(archive_payload("2025-01-15", 24), datetime(2025, 1, 15, 1))
    assert payload["hourly"]["time"][0] == "2025-01-15T00:00"


def test_slice_unknown_hour():
    with pytest.raises(fp.ReplayError):
        fp.slice_archive_payload(archive_payload("2025-01-15", 24), datetime(2025, 3, 1, 0))


def test_replay_reads_landing_index_and_marks_messages(s3):
    obj = f"{settings.LANDING_ARCHIVE_PREFIX}/run_id=r1/zone_id=CAS/2025-01-01_2025-12-31.json"
    s3.put_bytes(obj, json.dumps(archive_payload("2025-01-15", 48)).encode())
    s3.put_json(f"{settings.LANDING_ARCHIVE_PREFIX}/_index/model=best_match/zone_id=CAS/"
                "2025-01-01_2025-12-31.json", {"landing_object": obj})
    producer = FakeProducer()
    stats = fp.replay(load_zones(zone_ids=["CAS"]), datetime(2025, 1, 15, 6, tzinfo=timezone.utc),
                      hours=3, speed_seconds=0, producer=producer, topic="t")
    assert stats["published"] == 3
    headers = headers_to_dict(producer.sent[0]["headers"])
    assert headers["data_type"] == "replay" and headers["collector"] == "python-replay"
    body = json.loads(producer.sent[2]["value"])
    assert body["current"]["time"] == "2025-01-15T08:00"
    assert body["replay"]["landing_object"] == obj


def test_replay_without_archive_explains_what_to_do(s3):
    with pytest.raises(fp.ReplayError, match="collect_archive"):
        fp.find_archive_object(load_zones(zone_ids=["CAS"])[0], datetime(2020, 1, 1).date())
