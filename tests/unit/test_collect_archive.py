import json
import re
from datetime import date

import responses

from common import settings
from common.zones import load_zones
from ingestion.open_meteo import collect_archive as ca
from ingestion.open_meteo.client import OpenMeteoClient

ARCHIVE_RE = re.compile(re.escape(settings.OPEN_METEO_ARCHIVE_URL) + r".*")


def test_split_period_by_year():
    chunks = ca.split_period(date(2021, 3, 15), date(2023, 2, 1), "year")
    assert [c.label for c in chunks] == [
        "2021-03-15_2021-12-31", "2022-01-01_2022-12-31", "2023-01-01_2023-02-01"]


def test_split_period_by_month_handles_december():
    chunks = ca.split_period(date(2024, 11, 20), date(2025, 1, 10), "month")
    assert [c.label for c in chunks] == [
        "2024-11-20_2024-11-30", "2024-12-01_2024-12-31", "2025-01-01_2025-01-10"]


def test_clamp_end_respects_publication_delay():
    assert ca.clamp_end(date(2026, 12, 31), today=date(2026, 11, 27)) == date(2026, 11, 22)
    assert ca.clamp_end(date(2025, 12, 31), today=date(2026, 11, 27)) == date(2025, 12, 31)


def _read_manifest_lines(storage, run_id):
    keys = [k for k in storage.list_keys(f"{settings.LANDING_ARCHIVE_PREFIX}/run_id={run_id}/")
            if "/manifest_" in k]
    lines = []
    for key in keys:
        lines += [json.loads(l) for l in storage.get_bytes(key).decode().splitlines() if l]
    return lines


@responses.activate
def test_collect_writes_raw_payloads_manifest_and_index(s3, archive_json_bytes):
    responses.add(responses.GET, ARCHIVE_RE, body=archive_json_bytes, status=200)
    zones = load_zones(zone_ids=["CAS", "TNG"])
    summary = ca.collect(zones, date(2024, 1, 1), date(2025, 12, 31), run_id="archive_test",
                         client=OpenMeteoClient(min_interval_s=0))
    assert summary["success"] == 4 and summary["failed"] == 0 and summary["skipped"] == 0

    key = f"{settings.LANDING_ARCHIVE_PREFIX}/run_id=archive_test/zone_id=CAS/2024-01-01_2024-12-31.json"
    assert s3.get_bytes(key) == archive_json_bytes                 # payload d'origine intact

    lines = _read_manifest_lines(s3, "archive_test")
    assert len(lines) == 4
    first = next(l for l in lines if l["landing_object"] == key)
    assert first["payload_sha256"] == s3.sha256_bytes(archive_json_bytes)
    assert first["landing_uri"] == f"s3a://bronze/{key}"
    assert first["data_type"] == "historical" and first["source_model"] == "best_match"
    assert first["status"] == "success" and first["http_status"] == 200

    marker = f"{settings.LANDING_ARCHIVE_PREFIX}/_index/model=best_match/zone_id=CAS/2024-01-01_2024-12-31.json"
    assert s3.get_json(marker)["landing_object"] == key


@responses.activate
def test_second_run_skips_and_force_recollects(s3, archive_json_bytes):
    responses.add(responses.GET, ARCHIVE_RE, body=archive_json_bytes, status=200)
    zones = load_zones(zone_ids=["CAS"])
    client = OpenMeteoClient(min_interval_s=0)
    ca.collect(zones, date(2024, 1, 1), date(2024, 12, 31), run_id="r1", client=client)
    second = ca.collect(zones, date(2024, 1, 1), date(2024, 12, 31), run_id="r2", client=client)
    assert second["skipped"] == 1 and second["success"] == 0 and second["manifest"] is None
    assert len(responses.calls) == 1                                # cache : aucun appel API

    forced = ca.collect(zones, date(2024, 1, 1), date(2024, 12, 31), run_id="r3",
                        client=client, force=True)
    assert forced["success"] == 1 and len(responses.calls) == 2


@responses.activate
def test_failed_block_is_logged_without_index_marker(s3, archive_json_bytes):
    def callback(request):
        if "latitude=35.7595" in request.url:   # Tanger en erreur
            return 400, {}, json.dumps({"error": True, "reason": "invalid date"})
        return 200, {}, archive_json_bytes

    responses.add_callback(responses.GET, ARCHIVE_RE, callback=callback)
    zones = load_zones(zone_ids=["CAS", "TNG"])
    summary = ca.collect(zones, date(2024, 1, 1), date(2024, 12, 31), run_id="r_fail",
                         client=OpenMeteoClient(min_interval_s=0))
    assert summary["success"] == 1 and summary["failed"] == 1
    failed = [l for l in _read_manifest_lines(s3, "r_fail") if l["status"] == "failed"]
    assert failed[0]["zone_id"] == "TNG" and "invalid date" in failed[0]["error"]
    marker = f"{settings.LANDING_ARCHIVE_PREFIX}/_index/model=best_match/zone_id=TNG/2024-01-01_2024-12-31.json"
    assert not s3.exists(marker)                                    # sera retenté au prochain run


def test_dry_run_needs_no_network_nor_minio():
    summary = ca.collect(load_zones(pilot_only=True), date(2024, 1, 1), date(2025, 12, 31), dry_run=True)
    assert summary["planned"] == 10                                 # 5 zones pilotes x 2 ans


def test_cli_exit_code_reflects_failures(monkeypatch):
    monkeypatch.setattr(ca, "collect", lambda *a, **k: {"run_id": "x", "failed": 1})
    assert ca.main(["--start", "2024-01-01", "--end", "2024-01-31", "--no-clamp"]) == 1
