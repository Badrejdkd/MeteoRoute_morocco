"""Référentiel des zones météo (config/zones.csv).

Le fichier est la source de vérité unique : collecteur archive, producteur Forecast,
JSON pour NiFi et (plus tard) dim_zone en Gold le lisent tous.
"""

from __future__ import annotations

import csv
import re
from dataclasses import dataclass
from pathlib import Path

from common import settings

ZONE_ID_PATTERN = re.compile(r"^[A-Z0-9_-]{2,16}$")
REQUIRED_COLUMNS = ("zone_id", "zone_name", "latitude", "longitude")

# Emprise large du Maroc (WGS84) pour détecter une inversion lat/lon ou une coquille.
MOROCCO_BBOX = {"lat_min": 20.5, "lat_max": 36.1, "lon_min": -17.5, "lon_max": -0.9}


@dataclass(frozen=True)
class Zone:
    zone_id: str
    zone_name: str
    latitude: float
    longitude: float
    region: str = ""
    climate_group: str = ""
    pilot: bool = True

    def as_dict(self) -> dict:
        return {
            "zone_id": self.zone_id,
            "zone_name": self.zone_name,
            "latitude": self.latitude,
            "longitude": self.longitude,
            "region": self.region,
            "climate_group": self.climate_group,
        }


class ZoneFileError(ValueError):
    pass


def _parse_bool(value: str | None) -> bool:
    return str(value or "true").strip().lower() in {"true", "1", "yes", "oui", "y"}


def load_zones(
    path: str | Path | None = None,
    zone_ids: list[str] | None = None,
    pilot_only: bool = False,
) -> list[Zone]:
    """Charge et valide les zones. Lève ZoneFileError avec un message explicite."""
    path = Path(path) if path else settings.zones_file()
    if not path.exists():
        raise ZoneFileError(f"Fichier de zones introuvable : {path}")

    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle)
        missing = [c for c in REQUIRED_COLUMNS if c not in (reader.fieldnames or [])]
        if missing:
            raise ZoneFileError(f"Colonnes manquantes dans {path.name} : {missing}")
        rows = list(reader)

    zones: list[Zone] = []
    seen: set[str] = set()
    for line_no, row in enumerate(rows, start=2):
        zone_id = (row.get("zone_id") or "").strip().upper()
        if not ZONE_ID_PATTERN.match(zone_id):
            raise ZoneFileError(f"Ligne {line_no} : zone_id invalide '{zone_id}'")
        if zone_id in seen:
            raise ZoneFileError(f"Ligne {line_no} : zone_id en double '{zone_id}'")
        try:
            lat = float(row["latitude"])
            lon = float(row["longitude"])
        except (TypeError, ValueError) as exc:
            raise ZoneFileError(f"Ligne {line_no} : coordonnées non numériques") from exc
        if not (MOROCCO_BBOX["lat_min"] <= lat <= MOROCCO_BBOX["lat_max"]
                and MOROCCO_BBOX["lon_min"] <= lon <= MOROCCO_BBOX["lon_max"]):
            raise ZoneFileError(
                f"Ligne {line_no} : ({lat}, {lon}) hors de l'emprise du Maroc "
                "(latitude/longitude inversées ?)"
            )
        seen.add(zone_id)
        zones.append(
            Zone(
                zone_id=zone_id,
                zone_name=(row.get("zone_name") or "").strip(),
                latitude=lat,
                longitude=lon,
                region=(row.get("region") or "").strip(),
                climate_group=(row.get("climate_group") or "").strip(),
                pilot=_parse_bool(row.get("pilot")),
            )
        )

    if pilot_only:
        zones = [z for z in zones if z.pilot]
    if zone_ids:
        wanted = {z.strip().upper() for z in zone_ids if z.strip()}
        unknown = wanted - {z.zone_id for z in zones}
        if unknown:
            raise ZoneFileError(f"Zones inconnues : {sorted(unknown)}")
        zones = [z for z in zones if z.zone_id in wanted]
    if not zones:
        raise ZoneFileError("Aucune zone sélectionnée")
    return zones


def parse_zone_ids(value: str | None) -> list[str] | None:
    if not value:
        return None
    return [v for v in (s.strip() for s in value.split(",")) if v]
