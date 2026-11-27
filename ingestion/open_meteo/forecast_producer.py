"""Producteur Kafka Python — secours de NiFi et rejeu pour la démonstration (CDC §7.4).

NiFi reste la voie officielle (Forecast API -> Kafka). Ce script publie exactement le
même contrat (voir kafka_contract.py), ce qui permet :

  live    interroger la Forecast API et publier dans Kafka (si NiFi est indisponible) ;
  replay  rejouer heure par heure des mesures historiques RÉELLES déjà collectées en
          landing (archive), marquées data_type=replay. Sert de secours annoncé
          si l'API ou le réseau tombe pendant la soutenance.

Exemples (dans le conteneur `ingestion`, ou depuis le poste avec KAFKA_BOOTSTRAP=localhost:29092) :
    python -m ingestion.open_meteo.forecast_producer live --once
    python -m ingestion.open_meteo.forecast_producer live --interval-minutes 30
    python -m ingestion.open_meteo.forecast_producer replay --start 2025-01-15T00:00 --hours 12 --speed-seconds 5
"""

from __future__ import annotations

import argparse
import json
import re
import sys
import time
from datetime import date, datetime, timedelta, timezone

from common import settings, storage
from common.logs import setup_logging
from common.zones import Zone, load_zones, parse_zone_ids
from ingestion.open_meteo.client import OpenMeteoClient, OpenMeteoError, utc_now_iso
from ingestion.open_meteo.kafka_contract import build_headers

log = setup_logging("forecast_producer")

PAST_HOURS = 3       # t-3h .. t-1h
FORECAST_HOURS = 6   # t .. t+5h  (la cible ML porte sur t+1..t+3)


class ReplayError(RuntimeError):
    pass


# --------------------------------------------------------------------------- Kafka
def make_producer():
    from kafka import KafkaProducer

    return KafkaProducer(
        bootstrap_servers=settings.kafka_bootstrap(),
        client_id="meteoroute-forecast-producer",
        acks="all",
        retries=5,
        linger_ms=50,
        request_timeout_ms=30000,
    )


def publish(producer, topic: str, zone_id: str, value: bytes,
            headers: list[tuple[str, bytes]]) -> None:
    future = producer.send(topic, key=zone_id.encode("utf-8"), value=value, headers=headers)
    future.get(timeout=30)  # remonte l'erreur tout de suite plutôt que de perdre le message


# --------------------------------------------------------------------------- live
def live_once(zones: list[Zone], client: OpenMeteoClient, producer, topic: str,
              dlq_topic: str, model: str = settings.DEFAULT_MODEL) -> dict:
    stats = {"published": 0, "dlq": 0}
    for zone in zones:
        try:
            result = client.forecast(zone, PAST_HOURS, FORECAST_HOURS, model)
            headers = build_headers(
                zone_id=zone.zone_id, source="open-meteo", endpoint="forecast",
                data_type="forecast", source_model=model,
                fetched_at_utc=result.fetched_at_utc, collector="python-producer",
                request_url=result.url, http_status=result.status,
            )
            publish(producer, topic, zone.zone_id, result.content, headers)
            stats["published"] += 1
            log.info("-> %s | %s | %d octets", topic, zone.zone_id, len(result.content))
        except OpenMeteoError as exc:
            fetched_at = utc_now_iso()
            error = {"zone_id": zone.zone_id, "error": str(exc), "request_url": exc.url,
                     "http_status": exc.status, "fetched_at_utc": fetched_at}
            headers = build_headers(
                zone_id=zone.zone_id, source="open-meteo", endpoint="forecast",
                data_type="forecast", source_model=model, fetched_at_utc=fetched_at,
                collector="python-producer", request_url=exc.url or "",
                http_status=exc.status or "",
            )
            publish(producer, dlq_topic, zone.zone_id,
                    json.dumps(error).encode("utf-8"), headers)
            stats["dlq"] += 1
            log.error("-> %s | %s | %s", dlq_topic, zone.zone_id, exc)
    return stats


def seconds_until_next_slot(interval_minutes: int, now: datetime | None = None) -> float:
    """Aligne les collectes sur l'horloge (ex : xx:00 et xx:30 pour 30 min)."""
    now = now or datetime.now(timezone.utc)
    slot = interval_minutes * 60
    elapsed = (now.minute * 60 + now.second) % slot
    return float(slot - elapsed)


# --------------------------------------------------------------------------- replay
_CHUNK_RE = re.compile(r"(\d{4}-\d{2}-\d{2})_(\d{4}-\d{2}-\d{2})\.json$")


def find_archive_object(zone: Zone, day: date, model: str = settings.DEFAULT_MODEL) -> str:
    """Retrouve dans l'index de landing la réponse archive couvrant `day` pour la zone."""
    prefix = f"{settings.LANDING_ARCHIVE_PREFIX}/_index/model={model}/zone_id={zone.zone_id}/"
    for key in storage.list_keys(prefix):
        match = _CHUNK_RE.search(key)
        if match and date.fromisoformat(match.group(1)) <= day <= date.fromisoformat(match.group(2)):
            return storage.get_json(key)["landing_object"]
    raise ReplayError(
        f"Aucune donnée archive pour {zone.zone_id} le {day} : lancez d'abord collect_archive "
        "sur cette période."
    )


def slice_archive_payload(archive: dict, at: datetime, past_hours: int = PAST_HOURS,
                          forecast_hours: int = FORECAST_HOURS,
                          landing_object: str | None = None) -> dict:
    """Construit, à partir d'une réponse archive, un message de même forme que la Forecast API
    pour l'heure `at` : bloc `current` + fenêtre horaire [t-past, t+forecast[. Fonction pure."""
    hourly = archive.get("hourly") or {}
    times = hourly.get("time") or []
    stamp = at.strftime("%Y-%m-%dT%H:00")
    try:
        idx = times.index(stamp)
    except ValueError as exc:
        raise ReplayError(f"Heure {stamp} absente de la réponse archive") from exc

    lo, hi = max(0, idx - past_hours), min(len(times), idx + forecast_hours)
    units = archive.get("hourly_units") or {}
    variables = [k for k in hourly if k != "time"]
    payload = {k: archive[k] for k in ("latitude", "longitude", "elevation",
                                        "utc_offset_seconds", "timezone",
                                        "timezone_abbreviation") if k in archive}
    payload["current_units"] = {"time": "iso8601", "interval": "seconds",
                                **{v: units.get(v) for v in variables}}
    payload["current"] = {"time": times[idx], "interval": 3600,
                          **{v: hourly[v][idx] for v in variables}}
    payload["hourly_units"] = units
    payload["hourly"] = {k: v[lo:hi] for k, v in hourly.items()}
    payload["replay"] = {"source": "open-meteo-archive", "replayed_valid_time": times[idx],
                         "landing_object": landing_object,
                         "note": "Rejeu de mesures historiques réelles, pas une prévision"}
    return payload


def replay(zones: list[Zone], start: datetime, hours: int, speed_seconds: float,
           producer, topic: str, model: str = settings.DEFAULT_MODEL,
           loader=None) -> dict:
    loader = loader or (lambda key: storage.get_json(key))
    cache: dict[str, dict] = {}
    stats = {"published": 0}
    for step in range(hours):
        at = start + timedelta(hours=step)
        for zone in zones:
            obj = find_archive_object(zone, at.date(), model)
            if obj not in cache:
                cache[obj] = loader(obj)
            payload = slice_archive_payload(cache[obj], at, landing_object=obj)
            headers = build_headers(
                zone_id=zone.zone_id, source="open-meteo", endpoint="forecast",
                data_type="replay", source_model=model, fetched_at_utc=utc_now_iso(),
                collector="python-replay", request_url="", http_status=200,
            )
            publish(producer, topic, zone.zone_id,
                    json.dumps(payload, ensure_ascii=False).encode("utf-8"), headers)
            stats["published"] += 1
        log.info("replay %s publié pour %d zone(s)", at.strftime("%Y-%m-%dT%H:00Z"), len(zones))
        if speed_seconds and step < hours - 1:
            time.sleep(speed_seconds)
    return stats


# --------------------------------------------------------------------------- CLI
def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--zones-file", default=None)
    parser.add_argument("--zone-ids", default=None, help="ex : CAS,TNG")
    parser.add_argument("--model", default=settings.DEFAULT_MODEL)
    parser.add_argument("--topic", default=None, help="défaut : $KAFKA_TOPIC_METEO")
    sub = parser.add_subparsers(dest="mode", required=True)

    live_p = sub.add_parser("live", help="Forecast API -> Kafka")
    live_p.add_argument("--once", action="store_true", help="Une seule collecte puis arrêt")
    live_p.add_argument("--interval-minutes", type=int, default=30)

    replay_p = sub.add_parser("replay", help="Archive (landing) -> Kafka, heure par heure")
    replay_p.add_argument("--start", required=True, help="AAAA-MM-JJTHH:00 (UTC)")
    replay_p.add_argument("--hours", type=int, default=24)
    replay_p.add_argument("--speed-seconds", type=float, default=5.0,
                          help="Pause réelle entre deux heures simulées")
    args = parser.parse_args(argv)

    zones = load_zones(args.zones_file, parse_zone_ids(args.zone_ids))
    topic = args.topic or settings.kafka_topic_meteo()
    producer = make_producer()
    try:
        if args.mode == "live":
            client = OpenMeteoClient(min_interval_s=1.0)
            while True:
                stats = live_once(zones, client, producer, topic, settings.kafka_topic_dlq(),
                                  args.model)
                log.info("collecte terminée : %s", stats)
                if args.once:
                    break
                wait = seconds_until_next_slot(args.interval_minutes)
                log.info("prochaine collecte dans %.0f s", wait)
                time.sleep(wait)
        else:
            start = datetime.strptime(args.start, "%Y-%m-%dT%H:%M").replace(tzinfo=timezone.utc)
            stats = replay(zones, start, args.hours, args.speed_seconds, producer, topic,
                           args.model)
            log.info("replay terminé : %s", stats)
    except KeyboardInterrupt:
        log.info("arrêt demandé")
    finally:
        producer.flush()
        producer.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
