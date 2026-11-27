"""Paramètres partagés de la plateforme MeteoRoute Morocco.

Toutes les valeurs viennent de variables d'environnement, avec des valeurs par défaut
adaptées aux conteneurs Docker Compose (minio:9000, kafka:9092). Depuis votre poste,
surchargez S3_ENDPOINT=http://localhost:9000 et KAFKA_BOOTSTRAP=localhost:29092.

Les valeurs sont relues à chaque appel (pas de cache), ce qui permet aux tests de
modifier l'environnement.
"""

from __future__ import annotations

import os
from pathlib import Path

# Racine du dépôt (dossier qui contient common/, ingestion/, config/...)
REPO_ROOT = Path(__file__).resolve().parents[1]

# --- Open-Meteo (source S1) ---------------------------------------------------
OPEN_METEO_ARCHIVE_URL = "https://archive-api.open-meteo.com/v1/archive"
OPEN_METEO_FORECAST_URL = "https://api.open-meteo.com/v1/forecast"

# Variables horaires imposées par le cahier des charges (§2.1).
# Unités demandées explicitement : °C, %, mm, km/h (CDC §2.5).
HOURLY_VARIABLES: tuple[str, ...] = (
    "temperature_2m",
    "relative_humidity_2m",
    "precipitation",
    "weather_code",
    "wind_speed_10m",
    "wind_gusts_10m",
)

# Modèle par défaut : "best_match" = paramètre `models` non envoyé (choix automatique
# d'Open-Meteo, qui combine IFS, ERA5 et ERA5-Land pour l'archive). La valeur est
# toujours tracée dans les métadonnées (source_model).
DEFAULT_MODEL = "best_match"

# --- OpenStreetMap / Geofabrik (source S2) ----------------------------------------
GEOFABRIK_BASE_URL = "https://download.geofabrik.de/africa"
GEOFABRIK_REGION = "morocco"

# --- Clés dans le bucket Bronze -----------------------------------------------------
LANDING_ARCHIVE_PREFIX = "landing/open_meteo_archive"
LANDING_OSM_PREFIX = "landing/osm"
TABLE_METEO_ARCHIVE = "meteo_archive_raw"
TABLE_METEO_FORECAST = "meteo_forecast_raw"
TABLE_OSM_ROADS = "osm_roads_raw"
CHECKPOINTS_PREFIX = "_checkpoints"


def env(name: str, default: str) -> str:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


def s3_endpoint() -> str:
    return env("S3_ENDPOINT", "http://minio:9000")


def bronze_bucket() -> str:
    return env("BRONZE_BUCKET", "bronze")


def bronze_root() -> str:
    """Racine Bronze vue par Spark (S3A). Surchargeable pour les tests (file:///tmp/...)."""
    return env("BRONZE_ROOT", f"s3a://{bronze_bucket()}").rstrip("/")


def bronze_uri(*parts: str) -> str:
    return "/".join([bronze_root(), *[p.strip("/") for p in parts if p]])


def kafka_bootstrap() -> str:
    return env("KAFKA_BOOTSTRAP", "kafka:9092")


def kafka_topic_meteo() -> str:
    return env("KAFKA_TOPIC_METEO", "meteo-maroc-live")


def kafka_topic_dlq() -> str:
    return env("KAFKA_TOPIC_METEO_DLQ", f"{kafka_topic_meteo()}-dlq")


def zones_file() -> Path:
    return Path(env("ZONES_FILE", str(REPO_ROOT / "config" / "zones.csv")))


def user_agent() -> str:
    return env(
        "HTTP_USER_AGENT",
        "MeteoRoute-Morocco/1.0 (EMSI - projet academique non commercial)",
    )
