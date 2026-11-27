# Ingestion → Bronze — MeteoRoute Morocco (pôle R1 · Ingestion & flux)

Cette partie couvre le haut de l'architecture : les **trois flux d'entrée** et leur arrivée
dans la couche **Bronze** (Delta Lake sur MinIO).

| Flux | Source | Mode | Table Bronze produite |
|---|---|---|---|
| Open-Meteo / archive | Historical Weather API (S1) | Spark batch | `s3a://bronze/meteo_archive_raw` |
| Open-Meteo / Forecast | Forecast API (S1) | NiFi → Kafka → Spark Structured Streaming | `s3a://bronze/meteo_forecast_raw` |
| OpenStreetMap / Geofabrik | Extrait Maroc, GeoPackage (S2) | Import SIG batch | `s3a://bronze/osm_roads_raw` |

Ce qui est livré : collecteurs Python, jobs Spark, contrat Kafka, flux NiFi documenté,
producteur de secours avec rejeu, deux DAG Airflow, rapport de preuve d'ingestion,
57 tests automatisés et ce guide.

> **Règle Bronze appliquée partout :** on stocke ce que la source a renvoyé, **sans le
> modifier**, avec toutes les métadonnées de collecte. Les tables sont *append-only*.
> Le nettoyage, le typage, la déduplication et le filtrage relèvent de Silver (pôle R2).

---

## Sommaire

1. [Architecture de la partie](#1-architecture-de-la-partie)
2. [Fichiers livrés](#2-fichiers-livrés)
3. [Organisation dans MinIO](#3-organisation-dans-minio)
4. [Contrats de données](#4-contrats-de-données)
5. [Prérequis](#5-prérequis)
6. [Mise en route pas à pas](#6-mise-en-route-pas-à-pas)
7. [Configuration du flux NiFi](#7-configuration-du-flux-nifi)
8. [Vérifier les données en Bronze](#8-vérifier-les-données-en-bronze)
9. [Garanties : idempotence, rejouabilité, traçabilité](#9-garanties--idempotence-rejouabilité-traçabilité)
10. [Raccordement avec les autres pôles](#10-raccordement-avec-les-autres-pôles)
11. [Licences, quotas et bonnes pratiques](#11-licences-quotas-et-bonnes-pratiques)
12. [Dépannage](#12-dépannage)
13. [Traçabilité avec le cahier des charges](#13-traçabilité-avec-le-cahier-des-charges)
14. [Limites connues](#14-limites-connues)

---

## 1. Architecture de la partie

```mermaid
flowchart TB
    subgraph SOURCES["Sources"]
        A["Open-Meteo / archive<br/>séries horaires historiques"]
        F["Open-Meteo / Forecast<br/>relevés actualisés / prévisions"]
        O["OpenStreetMap / Geofabrik<br/>réseau routier, géométries"]
    end

    A -->|"collect_archive.py<br/>retries, débit, cache"| LA["landing/open_meteo_archive<br/>JSON brut + manifeste"]
    LA -->|"Spark batch<br/>meteo_archive_to_bronze.py"| BA[("bronze/meteo_archive_raw")]

    F -->|"NiFi InvokeHTTP<br/>toutes les 30 min"| K{{"Kafka<br/>meteo-maroc-live"}}
    P["forecast_producer.py<br/>secours / replay"] -.-> K
    K -->|"Spark Structured Streaming<br/>meteo_live_to_bronze.py"| BF[("bronze/meteo_forecast_raw")]

    O -->|"download_geofabrik.py<br/>SHA-256, snapshot"| LO["landing/osm<br/>fichier d'origine + roads.parquet + manifeste"]
    LO -->|"Spark batch<br/>osm_roads_to_bronze.py"| BO[("bronze/osm_roads_raw")]

    BA & BF & BO --> S["Silver (pôle R2)"]
```

**Pourquoi une zone d'atterrissage (`landing/`) avant les tables Delta ?**
Elle garde le fichier exact reçu (preuve d'ingestion, empreinte SHA-256) et sépare l'appel
réseau, lent et faillible, du traitement Spark. Si Spark échoue, on relance Spark sans
rappeler l'API. Si l'API échoue, les blocs déjà reçus ne sont pas perdus.

**Deux étapes par source batch :**

| Étape | Outil | Rôle |
|---|---|---|
| 1. Collecte | Python (conteneur `ingestion` ou tâche Airflow) | Appel API / téléchargement, dépôt brut dans `landing/`, manifeste |
| 2. Bronze | Spark (`spark-submit`) | Lecture de `landing/`, ajout des métadonnées, écriture Delta append-only |

---

## 2. Fichiers livrés

```
MeteoRoute-Morocco/
├── config/
│   └── zones.csv                         # référentiel des zones (5 zones pilotes), source de vérité unique
├── common/
│   ├── settings.py                       # endpoints, variables, chemins Bronze (surchargeables par env)
│   ├── zones.py                          # lecture + validation des zones (emprise du Maroc, doublons)
│   ├── storage.py                        # accès MinIO (boto3) : dépôt, empreinte, index, listes
│   ├── spark_session.py                  # SparkSession + utilitaires de table
│   └── logs.py                           # logs horodatés en UTC
├── ingestion/
│   ├── README.md                         # ce guide
│   ├── open_meteo/
│   │   ├── client.py                     # client HTTP : retries/backoff, limitation de débit, erreurs API
│   │   ├── collect_archive.py            # archive -> landing (blocs annuels, index, rejouable)
│   │   ├── kafka_contract.py             # contrat des messages Kafka (clé, valeur, en-têtes)
│   │   └── forecast_producer.py          # Forecast -> Kafka (secours NiFi) + replay de démonstration
│   ├── osm/
│   │   └── download_geofabrik.py         # Geofabrik -> landing (fichier brut + routes en Parquet WKB)
│   └── nifi/
│       ├── deploy_flow.py                # crée et démarre le flux NiFi via son API REST
│       ├── export_zones_json.py          # génère la liste des zones pour NiFi
│       └── zones_pilot.json              # contenu à coller dans GenerateFlowFile
├── processing/
│   ├── batch/
│   │   ├── meteo_archive_to_bronze.py    # landing archive -> Delta bronze/meteo_archive_raw
│   │   ├── osm_roads_to_bronze.py        # landing OSM -> Delta bronze/osm_roads_raw
│   │   └── bronze_report.py              # rapport JSON de preuve d'ingestion (recette)
│   └── streaming/
│       └── meteo_live_to_bronze.py       # Kafka -> Delta bronze/meteo_forecast_raw (lancé par spark-streaming)
├── orchestration/airflow/dags/
│   └── bronze_ingestion.py               # DAG bronze_meteo_archive et bronze_osm_roads
├── tests/                                # 57 tests (pytest) : API et MinIO simulés, Spark local
└── docker-compose.yml                    # + service `ingestion` (profil tools), image Spark enrichie
```

---

## 3. Organisation dans MinIO

Tout est dans le bucket `bronze` (créé par `minio-init`) :

```
bronze/
├── landing/
│   ├── open_meteo_archive/
│   │   ├── run_id=archive_20261127T150000Z/
│   │   │   ├── zone_id=CAS/2024-01-01_2024-12-31.json      # réponse API brute, octet pour octet
│   │   │   ├── zone_id=CAS/2025-01-01_2025-12-31.json
│   │   │   └── manifest_20261127T150412123456Z.jsonl        # 1 ligne par bloc (succès ou échec)
│   │   └── _index/model=best_match/zone_id=CAS/2024-01-01_2024-12-31.json   # "déjà collecté"
│   └── osm/
│       ├── snapshot_date=2026-11-26/sha256=1a2b3c4d5e6f/
│       │   ├── morocco-latest-free.gpkg.zip                  # fichier Geofabrik d'origine
│       │   ├── roads.parquet                                 # couche routes, géométrie WKB
│       │   └── manifest.json                                 # URL, version, empreinte, licence...
│       └── _index/<sha256>.json                              # "ce fichier exact est déjà importé"
├── meteo_archive_raw/        # table Delta
├── meteo_forecast_raw/       # table Delta (partitions ingest_date=...)
├── osm_roads_raw/            # table Delta (partitions snapshot_date=...)
├── _checkpoints/meteo_forecast_raw/   # offsets Kafka du streaming (ne pas supprimer)
└── _reports/                 # rapports JSON de bronze_report.py
```

---

## 4. Contrats de données

### 4.1 Variables et conventions (CDC §2.1, §2.5)

| Paramètre | Valeur envoyée à Open-Meteo |
|---|---|
| Variables horaires | `temperature_2m, relative_humidity_2m, precipitation, weather_code, wind_speed_10m, wind_gusts_10m` |
| Fuseau | `timezone=GMT` (tout en UTC) |
| Unités | `temperature_unit=celsius`, `wind_speed_unit=kmh`, `precipitation_unit=mm` |
| Modèle | `best_match` par défaut (paramètre `models` non envoyé) ; tracé dans `source_model` |
| Forecast | bloc `current` + fenêtre horaire `past_hours=3`, `forecast_hours=6` (t-3 h … t+5 h) |

Pour l'archive, *Best match* combine IFS, ERA5 et ERA5-Land. Les rafales (`wind_gusts_10m`)
sont absentes d'ERA5 seul : ne forcez pas `--model era5` sans le savoir.

### 4.2 `bronze/meteo_archive_raw` — 1 ligne = 1 réponse API (zone × bloc de période)

| Colonne | Type | Description |
|---|---|---|
| `landing_object` | string | Clé de l'objet brut dans MinIO. **Clé d'idempotence** |
| `run_id` | string | Lot de collecte |
| `source`, `endpoint`, `endpoint_url` | string | `open-meteo`, `archive`, URL de l'API |
| `data_type` | string | `historical` |
| `source_model` | string | `best_match` ou modèle explicite |
| `zone_id`, `zone_name`, `latitude`, `longitude` | string / double | Zone demandée (config/zones.csv) |
| `start_date`, `end_date` | date | Fenêtre demandée |
| `hourly_variables`, `timezone` | string | Paramètres demandés |
| `request_url` | string | URL exacte appelée, paramètres inclus |
| `http_status` | int | Code HTTP |
| `fetched_at_utc` | timestamp | Heure réelle de collecte |
| `elapsed_ms`, `retry_count` | long / int | Durée et nouvelles tentatives |
| `landing_uri` | string | `s3a://bronze/landing/...` |
| `payload_sha256`, `payload_bytes` | string / long | Empreinte et taille calculées à la collecte |
| `sha256_verified` | boolean | Empreinte recalculée par Spark identique ? |
| `payload_json` | string | **Réponse Open-Meteo d'origine** (`hourly.time[]`, `hourly.<variable>[]`, `hourly_units`…) |
| `bronze_ingested_at_utc`, `bronze_job` | timestamp / string | Traçabilité Bronze |

Volume pilote : 5 zones × 2 ans (2024–2025) = **10 lignes Bronze**, qui deviendront
**87 720 heures** en Silver (8 784 h en 2024, année bissextile, + 8 760 h en 2025, × 5 zones).

### 4.3 `bronze/meteo_forecast_raw` — 1 ligne = 1 message Kafka

| Colonne | Type | Description |
|---|---|---|
| `zone_id` | string | En-tête `zone_id`, ou clé Kafka à défaut |
| `data_type` | string | `forecast` (live) · `replay` (rejeu de mesures réelles) · `unknown` (sans en-têtes) |
| `source`, `endpoint`, `source_model`, `collector` | string | `collector` = `nifi`, `python-producer` ou `python-replay` |
| `fetched_at_utc` | timestamp | Heure d'appel de l'API |
| `request_url`, `http_status`, `schema_version` | string / int / string | |
| `message_key` | string | Clé Kafka |
| `payload_json` | string | Réponse Forecast d'origine (`current` + `hourly`) |
| `payload_sha256`, `payload_bytes` | string / int | |
| `headers` | map<string,string> | Tous les en-têtes Kafka |
| `kafka_topic`, `kafka_partition`, `kafka_offset`, `kafka_timestamp` | | Position exacte dans Kafka |
| `bronze_ingested_at_utc`, `ingest_date`, `bronze_job` | | `ingest_date` = partition |

### 4.4 `bronze/osm_roads_raw` — 1 ligne = 1 tronçon OSM d'un snapshot

| Colonne | Type | Description |
|---|---|---|
| `snapshot_date` | date | Date de l'extrait Geofabrik (partition) |
| `snapshot_sha256` | string | Empreinte du fichier téléchargé. **Clé d'idempotence** |
| `osm_id` | string | Identifiant OSM (texte : BIGINT en GeoPackage, VARCHAR en Shapefile) |
| `code`, `fclass` | int / string | Classe de route Geofabrik (`motorway`, `trunk`, `primary`…) |
| `name`, `ref`, `oneway`, `maxspeed`, `layer`, `bridge`, `tunnel` | | Attributs Geofabrik (souvent vides) |
| `geometry_wkb` | binary | Géométrie LINESTRING en WKB, **EPSG:4326** |
| `geometry_crs` | string | CRS lu dans le fichier |
| `layer_name`, `source_format`, `source_file`, `source_url` | string | Provenance exacte |
| `downloaded_at_utc`, `run_id` | timestamp / string | |
| `license`, `attribution` | string | ODbL, « © OpenStreetMap contributors » |
| `extra_attributes` | string (JSON) | Colonnes inattendues, conservées plutôt que perdues |

Aucun filtrage n'est fait ici : chemins, pistes et voies piétonnes sont conservés.
Le choix des classes utiles se fait en Silver.

### 4.5 Contrat Kafka (v1) — `ingestion/open_meteo/kafka_contract.py`

| Élément | Contenu |
|---|---|
| Topic | `meteo-maroc-live` (3 partitions, rétention 7 jours) · erreurs : `meteo-maroc-live-dlq` |
| Clé | `zone_id` → une zone reste toujours dans la même partition (ordre conservé) |
| Valeur | Réponse JSON Open-Meteo **inchangée** |
| En-têtes | `zone_id, source, endpoint, data_type, source_model, fetched_at_utc, collector, request_url, http_status, schema_version` |

NiFi et le producteur Python publient exactement ce contrat : le job de streaming ne
voit pas la différence, sauf via l'en-tête `collector`.

---

## 5. Prérequis

1. La stack de base tourne : `docker compose up -d` (MinIO, PostgreSQL, `minio-init` terminé).
2. Le `.env` contient `LAKEHOUSE_RW_ACCESS_KEY` / `LAKEHOUSE_RW_SECRET_KEY` (compte utilisé par
   les collecteurs et Spark).
3. Les fichiers de ce livrable sont copiés à la racine du dépôt, en gardant les chemins.
4. **Reconstruire l'image Spark** : elle contient maintenant `kafka-python` et les outils de test.

```powershell
docker compose --profile tools build ingestion
```

Le service `ingestion` (profil `tools`) est un conteneur à la demande, construit sur l'image
Spark. Il a tout ce qu'il faut : Python 3.10, Spark 3.5.5, Delta, S3A, GeoPandas, pyogrio et
kafka-python. Rien n'est à installer sur Windows. Chaque commande s'écrit sous la forme
`docker compose run --rm ingestion <commande>`.

---

## 6. Mise en route pas à pas

Toutes les commandes se lancent depuis la racine du dépôt (PowerShell ou cmd).

### Étape 0 — Lancer les tests (≈ 1 min)

```powershell
docker compose run --rm ingestion python3 -m pytest tests -q -p no:cacheprovider
```

Résultat attendu : `57 passed`. Les tests simulent l'API Open-Meteo, Geofabrik et MinIO.
Ils n'ont besoin ni d'Internet ni de Kafka.

### Étape 1 — Historique Open-Meteo (archive)

**1a. Vérifier ce qui va être appelé (aucun appel réseau) :**

```powershell
docker compose run --rm ingestion python3 -m ingestion.open_meteo.collect_archive --start 2024-01-01 --end 2025-12-31 --dry-run
```

**1b. Collecter le pilote (5 zones × 2 ans = 10 appels) :**

```powershell
docker compose run --rm ingestion python3 -m ingestion.open_meteo.collect_archive --start 2024-01-01 --end 2025-12-31
```

La dernière ligne affiche `RUN_ID=archive_...`. Un code de sortie non nul signale au moins un
bloc en échec : relancez simplement la même commande, les blocs déjà réussis sont sautés.

**1c. Charger en Bronze :**

```powershell
docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" processing/batch/meteo_archive_to_bronze.py
```

Résultat attendu : `10 réponse(s) ajoutée(s)`, suivi d'un tableau par zone. Relancez la
commande : vous obtenez `Rien de nouveau`. C'est la preuve d'idempotence.

**1d. Compléter l'historique pour le découpage ML (CDC §6.5 : entraînement 2021–2023) :**

```powershell
docker compose run --rm ingestion python3 -m ingestion.open_meteo.collect_archive --start 2021-01-01 --end 2023-12-31
docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" processing/batch/meteo_archive_to_bronze.py
```

Options utiles de `collect_archive` :

| Option | Effet |
|---|---|
| `--zone-ids CAS,TNG` | Limiter à certaines zones |
| `--chunk month` | Blocs mensuels au lieu d'annuels |
| `--model era5_land` | Forcer un modèle de réanalyse |
| `--min-interval 2` | Ralentir (2 s entre deux appels) en cas de HTTP 429 |
| `--force` | Recollecter un bloc déjà présent (l'ancien reste en Bronze) |
| `--zones-file config/zones_50.csv` | Autre référentiel (extension à 50 points) |

### Étape 2 — Réseau routier OSM (Geofabrik)

**2a. Télécharger et préparer :**

```powershell
docker compose run --rm ingestion python3 -m ingestion.osm.download_geofabrik
```

Le script télécharge `morocco-latest-free.gpkg.zip`, calcule son SHA-256, déduit la date du
snapshot, extrait la couche des routes et dépose le tout dans `landing/osm/`. Le
téléchargement fait plusieurs centaines de Mo : comptez quelques minutes.

Si l'URL du GeoPackage renvoie 404, utilisez le Shapefile (`--format shp`) ou passez l'URL
exacte relevée sur https://download.geofabrik.de/africa/morocco.html avec `--url`.
Relancer sur le même fichier ne fait rien (`snapshot identique déjà importé`).

**2b. Charger en Bronze :**

```powershell
docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g processing/batch/osm_roads_to_bronze.py
```

### Étape 3 — Flux temps réel (Forecast → NiFi → Kafka → Bronze)

**3a. Démarrer la voie speed** (reconstruit l'image utilisée par `spark-streaming`) :

```powershell
docker compose --profile speed up -d --build
docker compose logs -f spark-streaming
```

Le streaming affiche `meteo-maroc-live -> s3a://bronze/meteo_forecast_raw`, puis attend les
messages.

**3b. Configurer NiFi** : voir la [section 7](#7-configuration-du-flux-nifi), environ 15 minutes
la première fois.

**3c. Contrôler le flux de bout en bout :**

- Kafka UI → http://localhost:8090 → Topics → `meteo-maroc-live` → Messages : clé = `zone_id`,
  en-têtes du contrat visibles ;
- Spark UI → http://localhost:4040 → onglet *Structured Streaming* : un micro-batch par minute ;
- Bronze : voir la [section 8](#8-vérifier-les-données-en-bronze).

### Étape 4 — Producteur Python : secours de NiFi et replay de démonstration

À utiliser si NiFi n'est pas encore configuré, ou comme plan B pendant la soutenance.
La voie `speed` doit tourner.

```powershell
# Une collecte Forecast immédiate pour toutes les zones
docker compose run --rm ingestion python3 -m ingestion.open_meteo.forecast_producer live --once

# Collecte continue toutes les 30 min, alignée sur l'horloge (xx:00, xx:30)
docker compose run --rm ingestion python3 -m ingestion.open_meteo.forecast_producer live

# Replay : 12 heures de mesures RÉELLES du 15/01/2025, une heure toutes les 5 s
docker compose run --rm ingestion python3 -m ingestion.open_meteo.forecast_producer replay --start 2025-01-15T00:00 --hours 12 --speed-seconds 5
```

Le replay lit les réponses archive déjà en `landing/` : l'étape 1 doit avoir couvert la date,
mais ni Internet ni l'API ne sont nécessaires. Les messages portent `data_type=replay` et un
bloc `replay` dans le JSON. Comme le demande le CDC §7.4, le secours est **annoncé comme tel**
et ne se fait jamais passer pour une prévision.

### Étape 5 — Orchestration Airflow

```powershell
docker compose --profile batch --profile orchestration up -d --build
```

Dans Airflow (http://localhost:8088) :

| DAG | Tâches | Paramètres (*Trigger DAG w/ config*) |
|---|---|---|
| `bronze_meteo_archive` | `collect_archive_to_landing` → `landing_to_bronze_delta` | `start_date`, `end_date`, `zone_ids`, `chunk`, `model`, `force` |
| `bronze_osm_roads` | `download_geofabrik_to_landing` → `landing_to_bronze_delta` | `format` (`gpkg`/`shp`), `force` |

Le job Spark tourne sur le cluster (`spark://spark-master:7077`, driver dans le scheduler).
`landing_to_bronze_delta` s'exécute même si quelques blocs ont échoué : les blocs réussis
arrivent en Bronze, mais le run reste en échec pour attirer l'attention.

---

## 7. Configuration du flux NiFi

### Option rapide : déploiement automatique (recommandé)

NiFi doit tourner (`docker compose --profile speed up -d`). Ensuite :

```powershell
docker compose run --rm ingestion python3 -m ingestion.nifi.deploy_flow
```

Le script `ingestion/nifi/deploy_flow.py` passe par l'API REST de NiFi. Il :

1. attend que NiFi soit prêt (jusqu'à 5 minutes) et se connecte avec `NIFI_USERNAME` / `NIFI_PASSWORD` du `.env` ;
2. crée le groupe **MeteoRoute Forecast** avec les 8 processeurs et les connexions décrits ci-dessous ;
3. vérifie que chaque processeur est valide, sinon il s'arrête et affiche l'erreur ;
4. exporte la définition du flux dans `ingestion/nifi/meteoroute_forecast_flow.json` (à committer) ;
5. démarre le flux : une première collecte immédiate, puis une toutes les 30 minutes.

Options : `--schedule "15 min"` pour une autre fréquence, `--no-start` pour créer le flux sans
le démarrer. Si le groupe existe déjà, le script ne le duplique pas : supprimez-le dans
l'interface (clic droit → *Stop*, puis *Delete*) pour le recréer.

Ouvrez ensuite https://localhost:8443/nifi pour voir le flux. Chaque processeur peut être
ouvert (clic droit → *Configure*) pour comprendre et présenter son rôle.

### Option manuelle : construire le flux dans l'interface

Ouvrez https://localhost:8443/nifi (acceptez le certificat auto-signé), puis connectez-vous
avec `NIFI_USERNAME` / `NIFI_PASSWORD` du `.env`.

Les variables d'environnement `KAFKA_BOOTSTRAP` (`kafka:9092`) et `KAFKA_TOPIC_METEO` sont
injectées dans le conteneur par docker-compose. NiFi les lit avec `${KAFKA_BOOTSTRAP}`.

Créez un *Process Group* `MeteoRoute - Forecast vers Kafka`, puis ces processeurs :

```
GenerateFlowFile ─► SplitJson ─► EvaluateJsonPath ─► UpdateAttribute (avant appel)
                                                          │
                                                          ▼
                                            ┌──────── InvokeHTTP ◄─┐ Retry
                                            │ Response     │ No Retry / Failure
                                            ▼              ▼
                              UpdateAttribute (après)   PublishKafka_2_6 (DLQ)
                                            │
                                            ▼
                                   PublishKafka_2_6 ◄─┐ failure
```

| # | Processeur (nom à donner) | Propriétés à régler | Relations |
|---|---|---|---|
| 1 | **GenerateFlowFile** « Zones pilotes » | *Scheduling* → Run Schedule `30 min`. *Custom Text* = contenu de `ingestion/nifi/zones_pilot.json`. *Data Format* `Text` | success → 2 |
| 2 | **SplitJson** « Une zone par FlowFile » | *JsonPath Expression* `$.*` | split → 3 ; original et failure : auto-terminer |
| 3 | **EvaluateJsonPath** « Zone → attributs » | *Destination* `flowfile-attribute`. Propriétés ajoutées (+) : `zone_id` = `$.zone_id`, `latitude` = `$.latitude`, `longitude` = `$.longitude` | matched → 4 ; unmatched et failure : auto-terminer |
| 4 | **UpdateAttribute** « Contrat v1 (avant appel) » | Propriétés ajoutées : `source`=`open-meteo`, `endpoint`=`forecast`, `data_type`=`forecast`, `source_model`=`best_match`, `collector`=`nifi`, `schema_version`=`1`, `fetched_at_utc`=`${now():format("yyyy-MM-dd'T'HH:mm:ss'Z'", "GMT")}` | success → 5 |
| 5 | **InvokeHTTP** « Open-Meteo Forecast » | *HTTP Method* `GET`. *HTTP URL* : voir ci-dessous. *Socket Read Timeout* `30 secs`. *Settings* → Penalty Duration `60 sec` | Response → 6 ; Retry → **5 lui-même** ; No Retry et Failure → 8 ; Original : auto-terminer |
| 6 | **UpdateAttribute** « Contrat v1 (après appel) » | `request_url`=`${invokehttp.request.url}`, `http_status`=`${invokehttp.status.code}` | success → 7 |
| 7 | **PublishKafka_2_6** « Kafka meteo-maroc-live » | *Kafka Brokers* `${KAFKA_BOOTSTRAP}`. *Topic Name* `${KAFKA_TOPIC_METEO}`. *Use Transactions* `false`. *Delivery Guarantee* `Guarantee Replicated Delivery`. *Kafka Key* `${zone_id}`. *Attributes to Send as Headers (Regex)* : voir ci-dessous | success : auto-terminer ; failure → **7 lui-même** |
| 8 | **PublishKafka_2_6** « Kafka DLQ » | Mêmes réglages que 7, mais *Topic Name* `${KAFKA_TOPIC_METEO}-dlq` | success : auto-terminer ; failure → 8 |

**HTTP URL** (processeur 5, sur une seule ligne) :

```
https://api.open-meteo.com/v1/forecast?latitude=${latitude}&longitude=${longitude}&hourly=temperature_2m,relative_humidity_2m,precipitation,weather_code,wind_speed_10m,wind_gusts_10m&current=temperature_2m,relative_humidity_2m,precipitation,weather_code,wind_speed_10m,wind_gusts_10m&past_hours=3&forecast_hours=6&timezone=GMT&timeformat=iso8601&temperature_unit=celsius&wind_speed_unit=kmh&precipitation_unit=mm
```

**Attributes to Send as Headers (Regex)** (processeurs 7 et 8), identique à
`kafka_contract.NIFI_HEADER_REGEX` :

```
zone_id|source|endpoint|data_type|source_model|fetched_at_utc|collector|request_url|http_status|schema_version
```

Ensuite :

1. Sélectionnez tout → **Start**. GenerateFlowFile se déclenche tout de suite, puis toutes les 30 minutes.
2. Vérifiez les compteurs *In/Out* : 1 FlowFile → 5 zones → 5 messages Kafka.
3. **Versionnez le flux** : clic droit sur le Process Group → *Download flow definition* →
   enregistrez `ingestion/nifi/meteoroute_forecast_flow.json` et committez-le.
4. Pour la supervision (pôle R4) : *Controller Settings* → *Reporting Tasks* → ajoutez
   **PrometheusReportingTask** sur le port `9092`. Prometheus scrute déjà `nifi:9092`.

Quand vous modifiez `config/zones.csv`, régénérez la liste et recopiez-la dans GenerateFlowFile :

```powershell
docker compose run --rm ingestion sh -c "python3 -m ingestion.nifi.export_zones_json > ingestion/nifi/zones_pilot.json"
```

---

## 8. Vérifier les données en Bronze

### Rapport de preuve d'ingestion (à joindre au rapport et à la recette)

```powershell
docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" processing/batch/bronze_report.py
```

Pour chaque source, le rapport donne le nombre de lignes, les zones, la période, la dernière
ingestion, les contrôles SHA-256 et les snapshots OSM. Il est aussi enregistré dans
`s3://bronze/_reports/`.

### Exploration interactive

```powershell
docker compose run --rm ingestion /opt/spark/bin/pyspark --master "local[2]"
```

```python
archive = spark.read.format("delta").load("s3a://bronze/meteo_archive_raw")
archive.groupBy("zone_id").count().orderBy("zone_id").show()
archive.select("zone_id", "start_date", "end_date", "fetched_at_utc", "sha256_verified", "payload_bytes").show(truncate=False)

live = spark.read.format("delta").load("s3a://bronze/meteo_forecast_raw")
live.groupBy("zone_id", "collector", "data_type").count().show()
live.orderBy(live.kafka_timestamp.desc()).select("zone_id", "fetched_at_utc", "kafka_offset").show(5)

roads = spark.read.format("delta").load("s3a://bronze/osm_roads_raw")
roads.groupBy("snapshot_date", "fclass").count().orderBy("count", ascending=False).show(20)

# Historique Delta = journal d'audit (CDC §8.2)
spark.sql("DESCRIBE HISTORY delta.`s3a://bronze/meteo_archive_raw`").select("version", "timestamp", "operation", "operationMetrics").show(truncate=False)
```

Vous pouvez aussi parcourir les fichiers dans la console MinIO : http://localhost:9001 → bucket `bronze`.

---

## 9. Garanties : idempotence, rejouabilité, traçabilité

| Garantie | Mécanisme |
|---|---|
| **Payload intact** | Les octets reçus sont stockés tels quels. SHA-256 calculé à la collecte, recalculé par Spark (`sha256_verified`) |
| **Append-only** | Les tables sont créées avec `delta.appendOnly=true` : Delta refuse UPDATE et DELETE |
| **Pas de doublon technique** | Archive : `landing_object` déjà présent → ignoré. OSM : `snapshot_sha256` déjà présent → ignoré. Streaming : checkpoint Kafka + puits Delta transactionnel |
| **Rejouabilité** | Index `_index/` : relancer une collecte ne rappelle pas l'API pour les blocs réussis. Relancer Spark ne réinsère rien |
| **Répétition vs révision** | Une recollecte (`--force`) ou un nouveau message crée une nouvelle ligne avec un `fetched_at_utc` différent. Silver choisit selon la clé `zone_id + valid_time_utc + data_type + source_model` (CDC §3.3) |
| **Résilience API** | Retries avec backoff exponentiel sur 429/5xx (respect de `Retry-After`), délai minimal entre appels, erreurs 4xx tracées dans le manifeste, messages en échec vers la DLQ |
| **Traçabilité** | URL exacte, modèle, fenêtre, version du snapshot, date de collecte, empreinte, durée, nombre de tentatives, offsets Kafka |
| **UTC** | `timezone=GMT` côté API, `spark.sql.session.timeZone=UTC`, logs en UTC |

Pour supprimer volontairement des données Bronze (tests ratés en développement uniquement),
levez la protection, supprimez, puis remettez-la. Notez-le dans le rapport :

```sql
ALTER TABLE delta.`s3a://bronze/meteo_forecast_raw` SET TBLPROPERTIES ('delta.appendOnly' = 'false');
DELETE FROM delta.`s3a://bronze/meteo_forecast_raw` WHERE collector = 'python-replay';
ALTER TABLE delta.`s3a://bronze/meteo_forecast_raw` SET TBLPROPERTIES ('delta.appendOnly' = 'true');
```

---

## 10. Raccordement avec les autres pôles

### Pour R2 (Silver)

- **Déclencher Silver automatiquement** : chaque DAG Bronze publie un Dataset Airflow.
  Dans votre DAG Silver, il suffit d'écrire :

  ```python
  from airflow.datasets import Dataset
  schedule=[Dataset("s3a://bronze/meteo_archive_raw")]   # ou s3a://bronze/osm_roads_raw
  ```

- **Lire Bronze de façon incrémentale** : filtrez sur `bronze_ingested_at_utc` > dernier
  traitement, ou lisez la table en streaming (`spark.readStream.format("delta")`). Comme les
  tables sont append-only, ce mode de lecture est sans risque.

- **Déplier le payload archive en heures** (exemple vérifié sur Spark 3.5) :

  ```python
  from pyspark.sql import functions as F

  HOURLY = ("struct<hourly:struct<time:array<string>,temperature_2m:array<double>,"
            "relative_humidity_2m:array<double>,precipitation:array<double>,"
            "weather_code:array<int>,wind_speed_10m:array<double>,wind_gusts_10m:array<double>>>")
  raw = spark.read.format("delta").load("s3a://bronze/meteo_archive_raw")
  h = F.from_json("payload_json", HOURLY)["hourly"]
  hourly = (raw.select("zone_id", "source_model", "data_type", "fetched_at_utc",
                       F.inline(F.arrays_zip(
                           h["time"].alias("time"),
                           h["temperature_2m"].alias("temperature_c"),
                           h["relative_humidity_2m"].alias("relative_humidity_pct"),
                           h["precipitation"].alias("precipitation_mm"),
                           h["weather_code"].alias("weather_code"),
                           h["wind_speed_10m"].alias("wind_speed_kmh"),
                           h["wind_gusts_10m"].alias("wind_gusts_kmh"))))
            .withColumn("valid_time_utc", F.to_timestamp("time")).drop("time"))
  ```

  Les noms de sortie suivent le contrat A.1 du CDC (`precipitation_mm`, `wind_gusts_kmh`…).

- **Payload Forecast** : même structure `hourly`, plus un bloc `current`. Les heures
  postérieures à `fetched_at_utc` sont des **prévisions** (`issued_at = fetched_at_utc`) et
  doivent rester séparées des valeurs de référence (CDC §3.3). Les lignes `data_type=replay`
  sont à exclure des indicateurs « live », ou à signaler clairement.

- **OSM** : `geometry_wkb` se lit avec `shapely.wkb.loads` ou GeoPandas
  (`gpd.GeoSeries.from_wkb`), en EPSG:4326. Filtrez les classes utiles sur `fclass`.

### Pour R3 (ML)

L'historique 2021–2023 (entraînement), 2024 (validation) et 2025 (test) est collecté par
l'étape 1d. `source_model` permet de documenter l'origine réanalyse des données d'entraînement
et de la comparer aux conditions « forecast » (CDC §6.7).

### Pour R4 (orchestration et supervision)

- DAG `bronze_meteo_archive` et `bronze_osm_roads`, avec les Datasets associés ;
- métriques Prometheus disponibles : `spark-streaming:4040/metrics/prometheus` (micro-batchs),
  `kafka-exporter:9308` (lag, offsets), NiFi via PrometheusReportingTask (`nifi:9092`) ;
- `bronze_report.py` peut devenir une tâche de fin de DAG pour la page « qualité » du dashboard.

---

## 11. Licences, quotas et bonnes pratiques

| Source | Conditions | Ce qui est fait ici |
|---|---|---|
| Open-Meteo | Usage gratuit non commercial ; données sous **CC BY 4.0**, attribution requise | User-Agent identifiant le projet, 1 appel/s maximum par défaut, blocs annuels (peu d'appels), cache `_index/` |
| OpenStreetMap / Geofabrik | **ODbL 1.0**, attribution « © OpenStreetMap contributors » | Licence et attribution stockées dans le manifeste et dans chaque ligne Bronze ; un seul téléchargement par snapshot (index SHA-256) |

Merci de télécharger Geofabrik de façon responsable : ne relancez pas
`download_geofabrik` en boucle, l'index évite déjà les réimports inutiles.

À reprendre dans le dashboard et le rapport : « Données météo : Open-Meteo (CC BY 4.0) ·
Réseau routier : © OpenStreetMap contributors (ODbL) ».

---

## 12. Dépannage

| Symptôme | Cause probable | Solution |
|---|---|---|
| `Bucket 'bronze' inaccessible` | MinIO arrêté, `minio-init` non terminé, mauvais identifiants | `docker compose ps -a`, `docker compose logs minio-init`, vérifier le `.env` |
| `HTTP 429` dans les logs ou le manifeste | Trop d'appels Open-Meteo | `--min-interval 2`, réessayer plus tard ; les blocs réussis ne sont pas rappelés |
| `HTTP 400 : ... out of allowed range` | Date future ou pas encore publiée | `--end` est ramené à aujourd'hui moins 5 jours ; vérifier `--start` |
| `ClassNotFoundException ... S3AFileSystem` ou `delta` | Ancienne image Spark | `docker compose --profile tools build ingestion` puis `--build` sur les profils |
| `NoBrokersAvailable` (producteur) | Kafka arrêté | `docker compose --profile speed up -d` ; depuis Windows, utiliser `KAFKA_BOOTSTRAP=localhost:29092` |
| `spark-streaming` affiche « En attente du job » | Fichier absent du dépôt monté | Vérifier `processing/streaming/meteo_live_to_bronze.py` puis `docker compose restart spark-streaming` |
| Aucun message dans Kafka UI | Flux NiFi arrêté ou en erreur | Bulles rouges NiFi, file d'attente vers la DLQ, topic `meteo-maroc-live-dlq` |
| `Aucune couche 'roads' trouvée` | Mauvais fichier Geofabrik | `--format shp` ou `--url` exacte |
| `OutOfMemoryError` sur le job OSM | Driver trop petit | `--driver-memory 2g` (ou 3g) |
| `This table is configured to only allow appends` | Protection append-only Bronze | Normal : voir la fin de la section 9 |
| Replay : `Aucune donnée archive pour ...` | Date non collectée | Lancer l'étape 1 sur la période voulue |
| NiFi « invalid host header » | Mauvaise adresse | Utiliser exactement https://localhost:8443/nifi |

---

## 13. Traçabilité avec le cahier des charges

| Exigence | Où / preuve |
|---|---|
| §1.4 Deux sources hétérogènes, une preuve d'ingestion pour chacune | `landing/` (fichiers d'origine + manifestes), tables Bronze, `bronze_report.py` |
| §2.1 Variables, historique 2021–2025, forecast actualisé | `settings.HOURLY_VARIABLES`, étapes 1b et 1d, flux NiFi |
| §2.2 OSM Geofabrik, GeoPackage (Shapefile en repli), snapshot sauvegardé | `download_geofabrik.py`, `snapshot_date`, fichier d'origine conservé |
| §2.3 Hétérogénéité | Séries JSON horodatées (S1) vs géométries vectorielles WKB (S2), formats et fournisseurs différents |
| §2.5 URL/endpoint, modèle, fenêtre, version/snapshot, date d'extraction, empreinte | Manifestes et colonnes Bronze (section 4) |
| §2.5 UTC, unités explicites | Paramètres API + conventions Spark (section 4.1) |
| §2.5 Versionner schémas et scripts ; ne pas réécrire Bronze | `BRONZE_COLUMNS`, `kafka_contract.py`, Git ; `delta.appendOnly=true` |
| §2.5 Retries, backoff, limitation de débit, cache, rejouabilité | `client.py`, `_index/`, replay |
| §3.3 Clé commune + `collected_at` ; second passage sans croissance | `fetched_at_utc` ; tests `*_is_idempotent` |
| §4.1 Airflow déclenche l'historique par blocs | DAG `bronze_meteo_archive`, paramètre `chunk` |
| §4.2 NiFi ~30 min → Kafka `meteo-maroc-live` → Structured Streaming avec checkpoints | Section 7, `meteo_live_to_bronze.py` |
| §7.4 Replay horodaté de mesures réelles, annoncé comme tel | `forecast_producer.py replay`, `data_type=replay` |
| §8.2 Secrets hors Git, audit | Identifiants via `.env` ; `DESCRIBE HISTORY`, manifestes, logs UTC |
| §8.4 Attribution des sources | Colonnes `license` / `attribution`, section 11 |
| §10.2 Kafka → Bronze visible en ≤ 2 min | Micro-batch toutes les minutes (`STREAM_TRIGGER`) |

---

## 14. Limites connues

- **Ce qui a été testé hors Docker** : la logique Python (client, collecte, index, manifestes,
  contrat Kafka, replay, extraction OSM) et les transformations Spark des trois jobs (Spark 3.5.5
  local), avec API, Geofabrik et MinIO simulés : 51 tests verts. Les DAG ont été validés dans
  Airflow 2.11 (import sans erreur, commandes rendues).
- **À valider sur votre poste** : le build des images, les appels réels à Open-Meteo et
  Geofabrik, l'écriture Delta sur MinIO et le flux NiFi. Les étapes 0 à 3 de la section 6 couvrent ces points.
- **Nom du fichier Geofabrik** : le GeoPackage est supposé à
  `https://download.geofabrik.de/africa/morocco-latest-free.gpkg.zip`. Vérifiez-le sur la page
  Geofabrik du Maroc ; `--url` et `--format shp` permettent de s'adapter sans toucher au code.
- **Flux NiFi** : `deploy_flow.py` a été vérifié contre les noms de propriétés et les routes REST
  du code source de NiFi 1.28.1, et testé sur une API simulée, mais pas contre un vrai NiFi. Si
  un processeur est signalé invalide, le script s'arrête avant le démarrage et affiche l'erreur ;
  la construction manuelle (section 7) reste possible. Le producteur Python publie le même
  contrat en attendant.
- **Réanalyses vs prévisions** : l'archive (réanalyses) et le Forecast (modèles de prévision)
  n'ont pas la même nature. Ils sont stockés séparément et `data_type` / `source_model` sont
  toujours renseignés, mais la comparaison des distributions relève de Silver/ML (CDC §6.7).
