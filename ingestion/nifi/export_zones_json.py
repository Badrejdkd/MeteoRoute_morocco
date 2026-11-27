"""Génère le JSON des zones à coller dans NiFi (GenerateFlowFile > Custom Text).

config/zones.csv reste la source de vérité : relancez ce script après chaque
modification des zones, puis recopiez le résultat dans NiFi.

    python -m ingestion.nifi.export_zones_json > ingestion/nifi/zones_pilot.json
"""

from __future__ import annotations

import argparse
import json
import sys

from common.zones import load_zones, parse_zone_ids


def zones_json(zones_file: str | None = None, zone_ids: str | None = None) -> str:
    zones = load_zones(zones_file, parse_zone_ids(zone_ids))
    return json.dumps(
        [{"zone_id": z.zone_id, "zone_name": z.zone_name,
          "latitude": z.latitude, "longitude": z.longitude} for z in zones],
        ensure_ascii=False, indent=2,
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--zones-file", default=None)
    parser.add_argument("--zone-ids", default=None)
    args = parser.parse_args(argv)
    sys.stdout.write(zones_json(args.zones_file, args.zone_ids) + "\n")
    return 0


if __name__ == "__main__":
    sys.exit(main())
