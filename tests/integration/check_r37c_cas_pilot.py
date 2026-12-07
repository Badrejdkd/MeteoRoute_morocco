"""Contrôler en lecture seule une collecte pilote CAS R1 dans un bucket isolé."""
import argparse
from datetime import date, datetime, timedelta
import hashlib
import json
import math
from urllib.parse import parse_qs, urlsplit

from common import settings, storage
from common.zones import load_zones
from ingestion.open_meteo.client import build_archive_params
from ingestion.open_meteo.collect_archive import Chunk, index_key, payload_key
from processing.batch.meteo_archive_to_silver import EXPECTED_UNITS


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--bucket", required=True)
    p.add_argument("--run-id", required=True)
    args = p.parse_args()
    if not args.bucket.startswith("meteoroute-r37c-cas-") or not args.run_id.startswith("r37c_cas_"):
        raise ValueError("Bucket ou run pilote inattendu")
    zone = load_zones(zone_ids=["CAS"])[0]
    chunk = Chunk(date(2021, 1, 1), date(2021, 1, 7))
    raw_key = payload_key(args.run_id, zone, chunk)
    marker_key = index_key("best_match", zone, chunk)
    c = storage.client()
    objects = [obj for page in c.get_paginator("list_objects_v2").paginate(Bucket=args.bucket)
               for obj in page.get("Contents", [])]
    manifests = [x["Key"] for x in objects if x["Key"].startswith(
        f"{settings.LANDING_ARCHIVE_PREFIX}/run_id={args.run_id}/manifest_") and x["Key"].endswith(".jsonl")]
    if len(manifests) != 1 or {x["Key"] for x in objects} != {raw_key, marker_key, *manifests}:
        raise ValueError("Objets attendus : un JSON brut, son index et un manifeste")
    content = c.get_object(Bucket=args.bucket, Key=raw_key)["Body"].read()
    raw_head = c.head_object(Bucket=args.bucket, Key=raw_key)
    marker = json.loads(c.get_object(Bucket=args.bucket, Key=marker_key)["Body"].read())
    manifest_body = c.get_object(Bucket=args.bucket, Key=manifests[0])["Body"].read()
    records = [json.loads(line) for line in manifest_body.splitlines() if line.strip()]
    if len(records) != 1:
        raise ValueError("Le manifeste ne contient pas exactement un bloc")
    record = records[0]
    sha = hashlib.sha256(content).hexdigest()
    if not (record["status"] == "success" and record["http_status"] == 200 and
            record["zone_id"] == "CAS" and record["data_type"] == "historical" and
            record["source_model"] == "best_match" and record["run_id"] == args.run_id and
            record["start_date"] == "2021-01-01" and record["end_date"] == "2021-01-07" and
            record["landing_object"] == raw_key and record["payload_sha256"] == sha and
            marker["payload_sha256"] == sha and marker["landing_object"] == raw_key and
            raw_head["Metadata"].get("sha256") == sha and
            record["payload_bytes"] == raw_head["ContentLength"] == len(content) and
            record["landing_uri"] == f"s3a://{args.bucket}/{raw_key}"):
        raise ValueError("Provenance ou empreinte incohérente")
    url = urlsplit(record["request_url"])
    if f"{url.scheme}://{url.netloc}{url.path}" != settings.OPEN_METEO_ARCHIVE_URL:
        raise ValueError("Endpoint d'archive inattendu")
    params = {k: values[0] for k, values in parse_qs(url.query).items() if len(values) == 1}
    expected_params = build_archive_params(zone, chunk.start, chunk.end, "best_match")
    if params != expected_params or len(params) != len(parse_qs(url.query)):
        raise ValueError("Paramètres de collecte différents du contrat R1")
    body = json.loads(content)
    if body.get("timezone") not in ("GMT", "UTC") or body.get("utc_offset_seconds") != 0:
        raise ValueError("Réponse non UTC")
    if any(body.get("hourly_units", {}).get(k) != v for k, v in EXPECTED_UNITS.items()):
        raise ValueError("Unités horaires différentes du contrat R2")
    hourly = body["hourly"]
    times = hourly["time"]
    expected_times = [(datetime(2021, 1, 1) + timedelta(hours=i)).strftime("%Y-%m-%dT%H:%M") for i in range(168)]
    missing_times = sorted(set(expected_times) - set(times))
    extra_times = sorted(set(times) - set(expected_times))
    if times != expected_times or len(set(times)) != len(times):
        raise ValueError(f"Séquence horaire invalide : manquantes={missing_times}, supplémentaires={extra_times}")
    nulls = {}
    for name in settings.HOURLY_VARIABLES:
        values = hourly.get(name)
        if not isinstance(values, list) or len(values) != 168:
            raise ValueError(f"Tableau absent ou longueur incorrecte : {name}")
        nulls[name] = sum(v is None for v in values)
        for value in values:
            if value is None:
                continue
            if isinstance(value, bool) or not isinstance(value, (float, int)) or not math.isfinite(value):
                raise ValueError(f"Valeur non numérique ou non finie : {name}")
            if name == "weather_code" and not isinstance(value, int):
                raise ValueError("Code météo non entier")
            if name == "relative_humidity_2m" and not 0 <= value <= 100:
                raise ValueError("Humidité hors plage")
            if name in ("precipitation", "wind_speed_10m", "wind_gusts_10m") and value < 0:
                raise ValueError(f"Valeur négative : {name}")
    print(json.dumps({"bucket": args.bucket, "run_id": args.run_id, "zone": zone.zone_id,
        "zone_latitude": zone.latitude, "zone_longitude": zone.longitude,
        "grid_latitude": body.get("latitude"), "grid_longitude": body.get("longitude"),
        "request_url": record["request_url"], "status": record["http_status"],
        "fetched_at_utc": record["fetched_at_utc"], "elapsed_ms": record["elapsed_ms"],
        "retry_count": record["retry_count"], "hours": len(times), "first": times[0], "last": times[-1],
        "missing_hours": len(missing_times), "duplicate_hours": len(times) - len(set(times)),
        "nulls": nulls, "units": body["hourly_units"], "sha256": sha,
        "objects": [{"key": obj["Key"], "bytes": obj["Size"]} for obj in objects]}, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
