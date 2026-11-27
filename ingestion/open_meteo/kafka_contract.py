"""Contrat des messages Kafka du topic météo temps réel (v1).

Le même contrat est produit par NiFi (voie officielle) et par le producteur Python
(secours / replay), et lu par processing/streaming/meteo_live_to_bronze.py.

- clé      : zone_id (UTF-8) -> toutes les mesures d'une zone vont dans la même partition
- valeur   : réponse JSON Open-Meteo Forecast **inchangée** (octets d'origine)
- en-têtes : métadonnées de collecte ci-dessous (UTF-8)
"""

from __future__ import annotations

SCHEMA_VERSION = "1"

HEADER_KEYS: tuple[str, ...] = (
    "zone_id",          # identifiant de config/zones.csv
    "source",           # "open-meteo"
    "endpoint",         # "forecast"
    "data_type",        # "forecast" (live) | "replay" (rejeu de mesures historiques réelles)
    "source_model",     # "best_match" ou identifiant de modèle
    "fetched_at_utc",   # horodatage de collecte, ISO 8601 UTC (…Z)
    "collector",        # "nifi" | "python-producer" | "python-replay"
    "request_url",      # URL exacte appelée (vide en replay)
    "http_status",      # code HTTP de la réponse
    "schema_version",   # version de ce contrat
)

# Expression régulière à coller dans PublishKafka_2_6 > "Attributes to Send as Headers (Regex)"
NIFI_HEADER_REGEX = "|".join(HEADER_KEYS)


def build_headers(**values: object) -> list[tuple[str, bytes]]:
    """Construit les en-têtes Kafka dans l'ordre du contrat. Les clés inconnues sont refusées."""
    unknown = set(values) - set(HEADER_KEYS)
    if unknown:
        raise ValueError(f"En-têtes hors contrat : {sorted(unknown)}")
    values.setdefault("schema_version", SCHEMA_VERSION)
    missing = [k for k in ("zone_id", "data_type", "fetched_at_utc", "collector") if not values.get(k)]
    if missing:
        raise ValueError(f"En-têtes obligatoires manquants : {missing}")
    return [(key, str(values.get(key, "") or "").encode("utf-8")) for key in HEADER_KEYS]


def headers_to_dict(headers: list[tuple[str, bytes]] | None) -> dict[str, str]:
    return {k: (v or b"").decode("utf-8") for k, v in (headers or [])}
