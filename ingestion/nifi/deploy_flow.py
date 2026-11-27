"""Construit automatiquement le flux NiFi « Forecast -> Kafka » via l'API REST de NiFi.

Évite la configuration manuelle de la section 7 du README : le script crée le Process
Group « MeteoRoute Forecast », ses 8 processeurs et leurs connexions, vérifie qu'ils sont
valides, le démarre, puis exporte la définition du flux (versionnée dans Git).

    docker compose run --rm ingestion python3 -m ingestion.nifi.deploy_flow
    docker compose run --rm ingestion python3 -m ingestion.nifi.deploy_flow --no-start

Identifiants : NIFI_USERNAME / NIFI_PASSWORD, lus dans l'environnement ou dans le .env
à la racine du dépôt. Le script attend que NiFi soit prêt (jusqu'à 5 minutes).
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import socket
import sys
import time
import uuid
from pathlib import Path
from urllib.parse import urlparse

import requests
import urllib3

REPO_ROOT = Path(__file__).resolve().parents[2]
GROUP_NAME = "MeteoRoute Forecast"
FLOW_EXPORT = REPO_ROOT / "ingestion" / "nifi" / "meteoroute_forecast_flow.json"

VARIABLES = "temperature_2m,relative_humidity_2m,precipitation,weather_code,wind_speed_10m,wind_gusts_10m"
FORECAST_URL = (
    "https://api.open-meteo.com/v1/forecast?latitude=${latitude}&longitude=${longitude}"
    f"&hourly={VARIABLES}&current={VARIABLES}&past_hours=3&forecast_hours=6"
    "&timezone=GMT&timeformat=iso8601&temperature_unit=celsius&wind_speed_unit=kmh"
    "&precipitation_unit=mm"
)
HEADER_REGEX = ("zone_id|source|endpoint|data_type|source_model|fetched_at_utc|collector|"
                "request_url|http_status|schema_version")

STD = "org.apache.nifi.processors.standard"


def processors(zones_json: str, schedule: str) -> list[dict]:
    """Description déclarative du flux (même contenu que la section 7 du README)."""
    kafka_common = {
        "bootstrap.servers": "${KAFKA_BOOTSTRAP}",
        "use-transactions": "false",
        "acks": "all",
        "kafka-key": "${zone_id}",
        "attribute-name-regex": HEADER_REGEX,
    }
    return [
        {"key": "generate", "name": "1 - Zones pilotes (toutes les " + schedule + ")",
         "type": f"{STD}.GenerateFlowFile", "schedule": schedule,
         "properties": {"generate-ff-custom-text": zones_json, "Data Format": "Text"}},
        {"key": "split", "name": "2 - Une zone par FlowFile", "type": f"{STD}.SplitJson",
         "properties": {"JsonPath Expression": "$.*"},
         "terminate": ["original", "failure"]},
        {"key": "evaluate", "name": "3 - Zone vers attributs", "type": f"{STD}.EvaluateJsonPath",
         "properties": {"Destination": "flowfile-attribute", "zone_id": "$.zone_id",
                        "latitude": "$.latitude", "longitude": "$.longitude"},
         "terminate": ["unmatched", "failure"]},
        {"key": "meta_before", "name": "4 - Contrat v1 (avant appel)",
         "type": "org.apache.nifi.processors.attributes.UpdateAttribute",
         "properties": {"source": "open-meteo", "endpoint": "forecast", "data_type": "forecast",
                        "source_model": "best_match", "collector": "nifi", "schema_version": "1",
                        "fetched_at_utc": "${now():format(\"yyyy-MM-dd'T'HH:mm:ss'Z'\", \"GMT\")}"}},
        {"key": "invoke", "name": "5 - Open-Meteo Forecast", "type": f"{STD}.InvokeHTTP",
         "properties": {"HTTP Method": "GET", "Remote URL": FORECAST_URL},
         "terminate": ["Original"], "penalty": "60 sec"},
        {"key": "meta_after", "name": "6 - Contrat v1 (après appel)",
         "type": "org.apache.nifi.processors.attributes.UpdateAttribute",
         "properties": {"request_url": "${invokehttp.request.url}",
                        "http_status": "${invokehttp.status.code}"}},
        {"key": "kafka", "name": "7 - Kafka meteo-maroc-live",
         "type": "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6",
         "properties": {**kafka_common, "topic": "${KAFKA_TOPIC_METEO}"},
         "terminate": ["success"]},
        {"key": "dlq", "name": "8 - Kafka DLQ (appels en échec)",
         "type": "org.apache.nifi.processors.kafka.pubsub.PublishKafka_2_6",
         "properties": {**kafka_common, "topic": "${KAFKA_TOPIC_METEO}-dlq"},
         "terminate": ["success"]},
    ]


# (source, destination, relations)
CONNECTIONS = [
    ("generate", "split", ["success"]),
    ("split", "evaluate", ["split"]),
    ("evaluate", "meta_before", ["matched"]),
    ("meta_before", "invoke", ["success"]),
    ("invoke", "invoke", ["Retry"]),              # nouvel essai après pénalité
    ("invoke", "meta_after", ["Response"]),
    ("invoke", "dlq", ["No Retry", "Failure"]),
    ("meta_after", "kafka", ["success"]),
    ("kafka", "kafka", ["failure"]),               # Kafka indisponible : on réessaie
    ("dlq", "dlq", ["failure"]),
]

POSITIONS = {"generate": (0, 0), "split": (0, 200), "evaluate": (0, 400),
             "meta_before": (0, 600), "invoke": (0, 800), "meta_after": (0, 1000),
             "kafka": (0, 1200), "dlq": (500, 1000)}


# --------------------------------------------------------------------------- utilitaires
def read_env_file(path: Path) -> dict[str, str]:
    values: dict[str, str] = {}
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def zones_payload(zones_file: Path) -> str:
    with zones_file.open(encoding="utf-8-sig", newline="") as handle:
        rows = list(csv.DictReader(handle))
    zones = [{"zone_id": r["zone_id"].strip().upper(), "zone_name": r["zone_name"].strip(),
              "latitude": float(r["latitude"]), "longitude": float(r["longitude"])}
             for r in rows if r.get("zone_id")]
    if not zones:
        raise SystemExit(f"Aucune zone dans {zones_file}")
    return json.dumps(zones, ensure_ascii=False)


def default_url() -> str:
    if os.environ.get("NIFI_URL"):
        return os.environ["NIFI_URL"]
    return "https://nifi:8443" if Path("/.dockerenv").exists() else "https://localhost:8443"


class NiFi:
    """Client minimal de l'API REST NiFi 1.x (authentification single-user)."""

    def __init__(self, url: str, username: str, password: str):
        urllib3.disable_warnings(urllib3.exceptions.InsecureRequestWarning)
        parsed = urlparse(url)
        host, port = parsed.hostname, parsed.port or 8443
        self.session = requests.Session()
        self.session.verify = False            # certificat auto-signé de NiFi
        if host not in ("localhost", "127.0.0.1"):
            # Depuis un conteneur : NiFi n'accepte que les en-têtes Host déclarés
            # (localhost:8443). On joint son IP en présentant Host: localhost:8443.
            ip = socket.gethostbyname(host)
            self.base = f"https://{ip}:{port}/nifi-api"
            self.session.headers["Host"] = f"localhost:{port}"
        else:
            self.base = f"https://{host}:{port}/nifi-api"
        self.username, self.password = username, password
        self.client_id = str(uuid.uuid4())

    def login(self, wait_seconds: int = 300) -> None:
        deadline = time.monotonic() + wait_seconds
        last_error = None
        while time.monotonic() < deadline:
            try:
                response = self.session.post(
                    f"{self.base}/access/token", timeout=15,
                    data={"username": self.username, "password": self.password})
                if response.status_code in (200, 201):
                    self.session.headers["Authorization"] = f"Bearer {response.text.strip()}"
                    return
                if response.status_code in (400, 401, 403):
                    raise SystemExit(f"Connexion refusée par NiFi ({response.status_code}) : "
                                     "vérifiez NIFI_USERNAME / NIFI_PASSWORD dans .env")
                last_error = f"HTTP {response.status_code}"
            except requests.RequestException as exc:
                last_error = str(exc).splitlines()[0]
            print(f"... NiFi pas encore prêt ({last_error}), nouvel essai dans 10 s")
            time.sleep(10)
        raise SystemExit(f"NiFi injoignable après {wait_seconds} s : {last_error}")

    def _call(self, method: str, path: str, **kwargs):
        response = self.session.request(method, f"{self.base}{path}", timeout=30, **kwargs)
        if response.status_code >= 400:
            raise SystemExit(f"{method} {path} -> HTTP {response.status_code} : {response.text[:500]}")
        return response.json() if response.content else {}

    def get(self, path):
        return self._call("GET", path)

    def post(self, path, body):
        return self._call("POST", path, json=body)

    def put(self, path, body):
        return self._call("PUT", path, json=body)

    def revision(self, version: int = 0) -> dict:
        return {"version": version, "clientId": self.client_id}


# --------------------------------------------------------------------------- déploiement
def deploy(nifi: NiFi, zones_json: str, schedule: str, start: bool, export: bool) -> str:
    root = nifi.get("/flow/process-groups/root")["processGroupFlow"]["id"]
    existing = nifi.get(f"/process-groups/{root}/process-groups").get("processGroups", [])
    for group in existing:
        if group["component"]["name"] == GROUP_NAME:
            raise SystemExit(
                f"Le groupe '{GROUP_NAME}' existe déjà dans NiFi. Supprimez-le dans l'interface "
                "(clic droit > Stop, puis Delete) pour le recréer, ou gardez-le tel quel.")

    group = nifi.post(f"/process-groups/{root}/process-groups", {
        "revision": nifi.revision(),
        "component": {"name": GROUP_NAME, "position": {"x": 200.0, "y": 100.0}},
    })
    pg = group["id"]
    print(f"Groupe créé : {GROUP_NAME}")

    ids: dict[str, str] = {}
    for spec in processors(zones_json, schedule):
        x, y = POSITIONS[spec["key"]]
        created = nifi.post(f"/process-groups/{pg}/processors", {
            "revision": nifi.revision(),
            "component": {"type": spec["type"], "name": spec["name"],
                          "position": {"x": float(x), "y": float(y)}},
        })
        config = {"properties": spec["properties"],
                  "autoTerminatedRelationships": spec.get("terminate", [])}
        if spec.get("schedule"):
            config.update({"schedulingStrategy": "TIMER_DRIVEN",
                           "schedulingPeriod": spec["schedule"]})
        if spec.get("penalty"):
            config["penaltyDuration"] = spec["penalty"]
        nifi.put(f"/processors/{created['id']}", {
            "revision": nifi.revision(created["revision"]["version"]),
            "component": {"id": created["id"], "config": config},
        })
        ids[spec["key"]] = created["id"]
        print(f"  processeur : {spec['name']}")

    for source, destination, relations in CONNECTIONS:
        body = {
            "revision": nifi.revision(),
            "component": {
                "source": {"id": ids[source], "groupId": pg, "type": "PROCESSOR"},
                "destination": {"id": ids[destination], "groupId": pg, "type": "PROCESSOR"},
                "selectedRelationships": relations,
            },
        }
        if source == destination:          # boucle de retry : courbe à droite du processeur
            x, y = POSITIONS[source]
            body["component"]["bends"] = [{"x": x + 420.0, "y": y + 20.0},
                                          {"x": x + 420.0, "y": y + 80.0}]
        nifi.post(f"/process-groups/{pg}/connections", body)
        print(f"  connexion  : {source} -> {destination} {relations}")

    invalid = []
    for proc_id in ids.values():
        component = nifi.get(f"/processors/{proc_id}")["component"]
        if component.get("validationStatus") == "INVALID":
            invalid.append((component["name"], component.get("validationErrors")))
    if invalid:
        for name, errors in invalid:
            print(f"INVALIDE : {name} -> {errors}")
        raise SystemExit("Flux créé mais non démarré : corrigez les erreurs ci-dessus dans NiFi.")

    if export:
        try:
            definition = nifi.get(f"/process-groups/{pg}/download")
            FLOW_EXPORT.write_text(json.dumps(definition, indent=2, ensure_ascii=False),
                                   encoding="utf-8")
            print(f"Définition exportée : {FLOW_EXPORT.relative_to(REPO_ROOT)}")
        except (SystemExit, OSError) as exc:
            print(f"Export de la définition ignoré : {exc}")

    if start:
        nifi.put(f"/flow/process-groups/{pg}", {"id": pg, "state": "RUNNING"})
        print("Flux démarré : première collecte immédiate, puis toutes les " + schedule)
    return pg


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--url", default=default_url())
    parser.add_argument("--zones-file", default=str(REPO_ROOT / "config" / "zones.csv"))
    parser.add_argument("--schedule", default="30 min", help="Fréquence de collecte NiFi")
    parser.add_argument("--no-start", action="store_true", help="Créer sans démarrer")
    parser.add_argument("--no-export", action="store_true", help="Ne pas écrire le JSON du flux")
    parser.add_argument("--wait", type=int, default=300, help="Attente max du démarrage de NiFi (s)")
    args = parser.parse_args(argv)

    env_file = read_env_file(REPO_ROOT / ".env")
    username = os.environ.get("NIFI_USERNAME") or env_file.get("NIFI_USERNAME", "admin")
    password = os.environ.get("NIFI_PASSWORD") or env_file.get("NIFI_PASSWORD")
    if not password:
        raise SystemExit("NIFI_PASSWORD introuvable (ni dans l'environnement, ni dans .env)")

    print(f"Connexion à NiFi : {args.url} (utilisateur {username})")
    nifi = NiFi(args.url, username, password)
    nifi.login(args.wait)
    deploy(nifi, zones_payload(Path(args.zones_file)), args.schedule,
           start=not args.no_start, export=not args.no_export)
    print("Vérifiez : https://localhost:8443/nifi et Kafka UI http://localhost:8090")
    return 0


if __name__ == "__main__":
    sys.exit(main())
