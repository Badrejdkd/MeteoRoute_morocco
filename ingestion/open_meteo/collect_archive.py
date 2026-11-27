"""Collecte de l'historique Open-Meteo (Historical Weather API) vers la zone d'atterrissage Bronze.

Étape 1/2 de la voie batch météo : ce script appelle l'API et dépose chaque réponse
JSON **telle quelle** dans MinIO. L'étape 2 (processing/batch/meteo_archive_to_bronze.py,
Spark) transforme ces fichiers en table Delta `bronze/meteo_archive_raw`.

Organisation dans le bucket `bronze` :
    landing/open_meteo_archive/run_id=<run>/zone_id=<Z>/<debut>_<fin>.json   réponse brute
    landing/open_meteo_archive/run_id=<run>/manifest_<horodatage>.jsonl       métadonnées
    landing/open_meteo_archive/_index/model=<m>/zone_id=<Z>/<debut>_<fin>.json  marqueur "déjà collecté"

Rejouabilité : un bloc (zone, période, modèle) déjà collecté avec succès est sauté,
sauf avec --force (nouvelle extraction conservée à côté de l'ancienne : Bronze est
append-only, Silver choisira grâce à fetched_at_utc).

Exemples :
    python -m ingestion.open_meteo.collect_archive --start 2024-01-01 --end 2025-12-31
    python -m ingestion.open_meteo.collect_archive --start 2021-01-01 --end 2023-12-31 --zone-ids CAS,TNG
    python -m ingestion.open_meteo.collect_archive --start 2024-01-01 --end 2024-01-31 --dry-run
"""

from __future__ import annotations

import argparse
import sys
from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone

from common import settings, storage
from common.logs import setup_logging
from common.zones import Zone, load_zones, parse_zone_ids
from ingestion.open_meteo.client import OpenMeteoClient, OpenMeteoError, build_archive_params

log = setup_logging("collect_archive")

# Les réanalyses (ERA5 / ERA5-Land) sont publiées avec quelques jours de retard.
ARCHIVE_DELAY_DAYS = 5


@dataclass(frozen=True)
class Chunk:
    start: date
    end: date

    @property
    def label(self) -> str:
        return f"{self.start.isoformat()}_{self.end.isoformat()}"


def split_period(start: date, end: date, chunk: str = "year") -> list[Chunk]:
    """Découpe [start, end] en blocs alignés sur l'année ou le mois calendaire."""
    if end < start:
        raise ValueError(f"Période vide : {start} > {end}")
    chunks: list[Chunk] = []
    cursor = start
    while cursor <= end:
        if chunk == "year":
            block_end = date(cursor.year, 12, 31)
        elif chunk == "month":
            next_month = date(cursor.year + (cursor.month == 12), cursor.month % 12 + 1, 1)
            block_end = next_month - timedelta(days=1)
        else:
            raise ValueError("chunk doit valoir 'year' ou 'month'")
        block_end = min(block_end, end)
        chunks.append(Chunk(cursor, block_end))
        cursor = block_end + timedelta(days=1)
    return chunks


def clamp_end(end: date, today: date | None = None) -> date:
    today = today or datetime.now(timezone.utc).date()
    limit = today - timedelta(days=ARCHIVE_DELAY_DAYS)
    if end > limit:
        log.warning("end_date %s ramenée à %s (délai de publication des réanalyses)", end, limit)
        return limit
    return end


def new_run_id(prefix: str = "archive") -> str:
    return f"{prefix}_{datetime.now(timezone.utc).strftime('%Y%m%dT%H%M%SZ')}"


def payload_key(run_id: str, zone: Zone, chunk: Chunk) -> str:
    return (f"{settings.LANDING_ARCHIVE_PREFIX}/run_id={run_id}/"
            f"zone_id={zone.zone_id}/{chunk.label}.json")


def index_key(model: str, zone: Zone, chunk: Chunk) -> str:
    return (f"{settings.LANDING_ARCHIVE_PREFIX}/_index/model={model}/"
            f"zone_id={zone.zone_id}/{chunk.label}.json")


def manifest_key(run_id: str) -> str:
    stamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    return f"{settings.LANDING_ARCHIVE_PREFIX}/run_id={run_id}/manifest_{stamp}.jsonl"


def base_record(run_id: str, zone: Zone, chunk: Chunk, model: str) -> dict:
    return {
        "run_id": run_id,
        "source": "open-meteo",
        "endpoint": "archive",
        "endpoint_url": settings.OPEN_METEO_ARCHIVE_URL,
        "data_type": "historical",
        "source_model": model,
        "zone_id": zone.zone_id,
        "zone_name": zone.zone_name,
        "latitude": zone.latitude,
        "longitude": zone.longitude,
        "start_date": chunk.start.isoformat(),
        "end_date": chunk.end.isoformat(),
        "hourly_variables": ",".join(settings.HOURLY_VARIABLES),
        "timezone": "GMT",
    }


def collect(zones: list[Zone], start: date, end: date, chunk: str = "year",
            model: str = settings.DEFAULT_MODEL, run_id: str | None = None,
            force: bool = False, dry_run: bool = False,
            client: OpenMeteoClient | None = None) -> dict:
    """Collecte tous les blocs et renvoie un résumé {run_id, success, skipped, failed, manifest}."""
    run_id = run_id or new_run_id()
    chunks = split_period(start, end, chunk)
    log.info("run_id=%s | %d zone(s) x %d bloc(s) | %s -> %s | modèle=%s",
             run_id, len(zones), len(chunks), start, end, model)

    if dry_run:
        for zone in zones:
            for block in chunks:
                params = build_archive_params(zone, block.start, block.end, model)
                log.info("[dry-run] %s %s %s", zone.zone_id, block.label, params)
        return {"run_id": run_id, "success": 0, "skipped": 0, "failed": 0,
                "planned": len(zones) * len(chunks), "manifest": None}

    storage.check_bucket()
    client = client or OpenMeteoClient()
    records: list[dict] = []
    summary = {"run_id": run_id, "success": 0, "skipped": 0, "failed": 0}

    for zone in zones:
        for block in chunks:
            marker = index_key(model, zone, block)
            if not force and storage.exists(marker):
                log.info("SKIP %s %s (déjà collecté, --force pour refaire)", zone.zone_id, block.label)
                summary["skipped"] += 1
                continue

            record = base_record(run_id, zone, block, model)
            try:
                result = client.archive(zone, block.start, block.end, model)
                key = payload_key(run_id, zone, block)
                digest = storage.put_bytes(
                    key, result.content, "application/json",
                    metadata={"zone_id": zone.zone_id, "fetched_at_utc": result.fetched_at_utc},
                )
                record.update({
                    "status": "success",
                    "request_url": result.url,
                    "http_status": result.status,
                    "fetched_at_utc": result.fetched_at_utc,
                    "elapsed_ms": result.elapsed_ms,
                    "retry_count": result.retry_count,
                    "landing_object": key,
                    "landing_uri": settings.bronze_uri(key),
                    "payload_sha256": digest,
                    "payload_bytes": len(result.content),
                    "error": None,
                })
                storage.put_json(marker, {k: record[k] for k in (
                    "run_id", "zone_id", "start_date", "end_date", "source_model",
                    "fetched_at_utc", "landing_object", "payload_sha256")})
                summary["success"] += 1
                log.info("OK   %s %s | %d octets | %d ms | retries=%d",
                         zone.zone_id, block.label, len(result.content),
                         result.elapsed_ms, result.retry_count)
            except OpenMeteoError as exc:
                record.update({
                    "status": "failed",
                    "request_url": exc.url,
                    "http_status": exc.status,
                    "fetched_at_utc": None,
                    "error": str(exc),
                })
                summary["failed"] += 1
                log.error("FAIL %s %s | %s", zone.zone_id, block.label, exc)
            records.append(record)

    summary["manifest"] = None
    if records:
        key = manifest_key(run_id)
        storage.put_jsonl(key, records)
        summary["manifest"] = key
    log.info("Terminé : %s", summary)
    return summary


def _parse_date(value: str) -> date:
    return datetime.strptime(value, "%Y-%m-%d").date()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--start", required=True, type=_parse_date, help="AAAA-MM-JJ (inclus)")
    parser.add_argument("--end", required=True, type=_parse_date, help="AAAA-MM-JJ (inclus)")
    parser.add_argument("--zones-file", default=None, help="CSV des zones (défaut : config/zones.csv)")
    parser.add_argument("--zone-ids", default=None, help="Sous-ensemble, ex : CAS,TNG")
    parser.add_argument("--pilot-only", action="store_true", help="Seulement les zones pilot=true")
    parser.add_argument("--chunk", choices=("year", "month"), default="year")
    parser.add_argument("--model", default=settings.DEFAULT_MODEL,
                        help="best_match (défaut) ou identifiant Open-Meteo, ex : era5_land")
    parser.add_argument("--run-id", default=None, help="Identifiant de lot (défaut : horodatage)")
    parser.add_argument("--min-interval", type=float, default=1.0,
                        help="Secondes minimum entre deux appels API (limitation de débit)")
    parser.add_argument("--force", action="store_true", help="Recollecte même si déjà présent")
    parser.add_argument("--dry-run", action="store_true", help="Affiche les appels sans les faire")
    parser.add_argument("--no-clamp", action="store_true",
                        help=f"Ne pas ramener --end à aujourd'hui - {ARCHIVE_DELAY_DAYS} jours")
    args = parser.parse_args(argv)

    zones = load_zones(args.zones_file, parse_zone_ids(args.zone_ids), args.pilot_only)
    end = args.end if args.no_clamp else clamp_end(args.end)
    summary = collect(
        zones, args.start, end, chunk=args.chunk, model=args.model, run_id=args.run_id,
        force=args.force, dry_run=args.dry_run,
        client=OpenMeteoClient(min_interval_s=args.min_interval),
    )
    print(f"RUN_ID={summary['run_id']}")
    return 1 if summary["failed"] else 0


if __name__ == "__main__":
    sys.exit(main())
