# MeteoRoute Morocco — Vigie Météo-Routes

Plateforme Big Data de vigilance météo-routière au Maroc (EMSI, projet Big Data).
Architecture **Lambda + médaillon** : sources → **Bronze** → Silver → Gold, sur Delta Lake / MinIO,
avec Kafka, NiFi, Spark, Airflow, MLflow et Grafana dans Docker Compose.

| Pôle | Partie | Statut | Guide |
|---|---|---|---|
| R1 — Ingestion & flux | Sources → Bronze (archive, temps réel, OSM) | ✅ Prêt | ce fichier + [`ingestion/README.md`](ingestion/README.md) |
| R2 — Lakehouse & SIG | Bronze → Silver, qualité, jointure spatiale | à compléter | — |
| R3 — Analytique & ML | Gold, cube, 3 modèles MLlib | à compléter | — |
| R4 — Orchestration & supervision | Airflow, dashboard, Grafana | à compléter | — |

---

## 1. Ce que fait la partie Ingestion → Bronze

Trois flux alimentent la couche Bronze, sans jamais modifier les données reçues :

```
1. Archive Open-Meteo  (2021-2025)   Script Python ─► MinIO landing ─► Spark batch     ─► bronze/meteo_archive_raw
2. Forecast Open-Meteo (temps réel)  NiFi (30 min) ─► Kafka         ─► Spark Streaming ─► bronze/meteo_forecast_raw
3. OSM Geofabrik (routes du Maroc)   Script Python ─► MinIO landing ─► Spark batch     ─► bronze/osm_roads_raw
```

- Les flux **1** et **3** sont des imports **batch** : on les lance une fois, ils s'arrêtent.
- Le flux **2** est la voie **temps réel** : une fois démarré, il tourne tout seul.

---

## 2. Installation (une seule fois)

### Prérequis

- **Docker Desktop** avec au moins **8 Go de RAM** alloués (*Settings → Resources*), 12 Go recommandés pour tout lancer.
- **Git**.
- Une connexion Internet : APIs Open-Meteo et Geofabrik, et le téléchargement des images.

### Étapes

```powershell
git clone <url-du-depot> MeteoRoute-Morocco
cd MeteoRoute-Morocco

# 1. Créer votre fichier de secrets (jamais commité)
copy .env.example .env          # Mac/Linux : cp .env.example .env
```

Ouvrez `.env` et changez les mots de passe :
- **lettres et chiffres uniquement** (ils sont insérés dans des URL de connexion) ;
- `NIFI_PASSWORD` et `NIFI_SENSITIVE_PROPS_KEY` : **12 caractères minimum**.

```powershell
# 2. Construire l'image d'outils (5 à 10 min la première fois)
docker compose --profile tools build ingestion

# 3. Démarrer le cœur : MinIO + PostgreSQL (+ création des buckets et des comptes)
docker compose up -d

# 4. Vérifier que tout est en place : doit afficher "57 passed"
docker compose run --rm ingestion python3 -m pytest tests -q -p no:cacheprovider
```

---

## 3. Lancer les trois flux

Toutes les commandes se lancent **depuis la racine du dépôt**.

### Flux 1 — Archive Open-Meteo (historique 2021–2025)

```powershell
docker compose run --rm ingestion python3 -m ingestion.open_meteo.collect_archive --start 2021-01-01 --end 2025-12-31
docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" processing/batch/meteo_archive_to_bronze.py
```

✅ **C'est bon si :**
- la collecte se termine par `'success': 25, 'failed': 0` (5 villes × 5 ans) ;
- Spark affiche `25 réponse(s) ajoutée(s)`.

Relancer ces commandes ne crée aucun doublon : la collecte affiche `SKIP` et Spark `Rien de nouveau`.

### Flux 2 — Forecast temps réel (NiFi → Kafka → Spark Streaming)

```powershell
# Démarre Kafka, NiFi, Kafka UI et Spark Streaming (premier lancement : téléchargement de NiFi, > 1 Go)
docker compose --profile speed up -d --build

# Crée et démarre le flux NiFi automatiquement (attend que NiFi soit prêt, jusqu'à 5 min)
docker compose run --rm ingestion python3 -m ingestion.nifi.deploy_flow
```

✅ **C'est bon si :**
- le script se termine par `Flux démarré` ;
- Kafka UI (http://localhost:8090 → *Topics* → `meteo-maroc-live`) reçoit 5 messages ;
- 1 à 2 minutes plus tard, `bronze/meteo_forecast_raw/` apparaît dans MinIO.

Ensuite, **rien à relancer** : NiFi collecte toutes les 30 minutes et Spark range chaque minute.

> Si le script répond `Le groupe 'MeteoRoute Forecast' existe déjà`, le flux est déjà en place.
> Vérifiez simplement dans NiFi que ses 8 processeurs sont démarrés (▶).

### Flux 3 — Réseau routier OSM (Geofabrik)

```powershell
docker compose run --rm ingestion python3 -m ingestion.osm.download_geofabrik
docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g processing/batch/osm_roads_to_bronze.py
```

✅ **C'est bon si :**
- le téléchargement se termine par `OK snapshot AAAA-MM-JJ | couche gis_osm_roads_free | N tronçons` ;
- Spark affiche `snapshot ... : N tronçons`, avec le même N.

En cas d'erreur 404 sur le téléchargement, ajoutez `--format shp`.

---

## 4. Vérifier que tout fonctionne

```powershell
docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" processing/batch/bronze_report.py
```

| Table Bronze | Résultat attendu |
|---|---|
| `meteo_archive_raw` | `rows_api_responses: 25`, 5 zones, période 2021-01-01 → 2025-12-31, `sha256_mismatches: 0` |
| `meteo_forecast_raw` | au moins 5 lignes, avec `nifi/forecast` dans `by_collector_and_type` |
| `osm_roads_raw` | un snapshot avec son nombre de tronçons |

Le rapport est aussi enregistré dans MinIO (`bronze/_reports/`) : c'est la preuve d'ingestion pour la recette.

---

## 5. Interfaces web

| Outil | Adresse | Connexion (voir `.env`) | À regarder |
|---|---|---|---|
| MinIO | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | Bucket `bronze` : `landing/` et les 3 tables |
| NiFi | **https**://localhost:8443/nifi | `NIFI_USERNAME` / `NIFI_PASSWORD` | Groupe *MeteoRoute Forecast* (accepter le certificat auto-signé) |
| Kafka UI | http://localhost:8090 | — | Topic `meteo-maroc-live` → *Messages* |
| Spark Streaming | http://localhost:4040 | — | Onglet *Structured Streaming* |
| Spark Master | http://localhost:8080 | — | Profil `batch` |
| Airflow | http://localhost:8088 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | DAG `bronze_meteo_archive`, `bronze_osm_roads` (profils `batch` + `orchestration`) |
| Grafana | http://localhost:3000 | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` | Profil `monitoring` |

---

## 6. Au quotidien

```powershell
# Après un redémarrage du PC : relancer le cœur et la voie temps réel
docker compose up -d
docker compose --profile speed up -d

# Voir ce qui tourne
docker compose ps

# Arrêter la voie temps réel (les données restent dans MinIO)
docker compose stop nifi spark-streaming kafka-ui kafka

# Tout arrêter
docker compose --profile "*" stop
```

Les données Bronze restent dans les volumes Docker. Il n'est **pas** nécessaire de refaire les flux 1 et 3 après un redémarrage.

**Déclencher une collecte NiFi tout de suite** : dans NiFi, double-cliquez sur *MeteoRoute Forecast*,
puis clic droit sur `1 - Zones pilotes` → **Run Once**.

**Changer la fréquence NiFi** : clic droit sur `1 - Zones pilotes` → *Stop* → *Configure* → onglet
*Scheduling* → *Run Schedule* (`30 min`, `15 min`…) → *Apply* → *Start*.
Évitez de descendre sous 15 min en usage normal : quota gratuit Open-Meteo, et des valeurs qui ne changent pas plus vite.

---

## 7. Plan B si NiFi ou l'API ne répondent pas

Le script Python publie dans Kafka le même format que NiFi :

```powershell
# Une collecte Forecast immédiate (5 messages)
docker compose run --rm ingestion python3 -m ingestion.open_meteo.forecast_producer live --once

# Rejeu de vraies mesures historiques, sans API, 1 heure simulée par seconde (démo)
docker compose run --rm ingestion python3 -m ingestion.open_meteo.forecast_producer replay --start 2025-01-15T00:00 --hours 24 --speed-seconds 1
```

Les messages du rejeu sont marqués `data_type=replay` : ils ne se font jamais passer pour une prévision réelle.

---

## 8. Dépannage rapide

| Symptôme | Solution |
|---|---|
| `required variable ... is missing a value` | Le `.env` est absent ou incomplet : `copy .env.example .env`, puis compléter |
| `Bucket 'bronze' inaccessible` | `docker compose up -d`, puis `docker compose logs minio-init` |
| Des tests en `skipped` au lieu de `57 passed` | L'image n'est pas à jour : `docker compose --profile tools build ingestion` |
| Le téléchargement de NiFi semble bloqué | `Ctrl+C`, puis `docker pull apache/nifi:1.28.1` pour voir la progression, et relancer |
| La page NiFi ne s'ouvre pas | Attendre 2 à 3 minutes après le démarrage, et utiliser **https** |
| `Connexion refusée par NiFi` | Vérifier `NIFI_PASSWORD` dans `.env` (12 caractères minimum) |
| Kafka UI vide | Le flux NiFi est arrêté : clic droit sur le groupe → *Start* |
| `HTTP 429` pendant la collecte | Trop d'appels à l'API : attendre, puis relancer (les blocs réussis sont sautés) |
| `OutOfMemoryError` sur le job OSM | Remplacer `--driver-memory 2g` par `3g` |
| `Found orphan containers` | Avertissement sans gravité : `docker compose up -d --remove-orphans` |

---

## 9. Pour les autres pôles : ce que Bronze met à disposition

| Table | Chemin | Grain | Contenu principal |
|---|---|---|---|
| `meteo_archive_raw` | `s3a://bronze/meteo_archive_raw` | 1 réponse API (zone × année) | `payload_json` : 8 760 heures × 6 variables |
| `meteo_forecast_raw` | `s3a://bronze/meteo_forecast_raw` | 1 message Kafka (zone × collecte) | `payload_json` : situation actuelle + 9 heures |
| `osm_roads_raw` | `s3a://bronze/osm_roads_raw` | 1 tronçon de route | `fclass`, `geometry_wkb` (EPSG:4326) |

- **Lire une table** : `spark.read.format("delta").load("s3a://bronze/meteo_archive_raw")`.
- **Déclencher Silver automatiquement** après un import (Airflow) : `schedule=[Dataset("s3a://bronze/meteo_archive_raw")]`.
- **Déplier le JSON en heures** : un exemple prêt à copier est dans [`ingestion/README.md`](ingestion/README.md), section 10.
- Les tables sont **append-only** : on ne modifie ni ne supprime rien en Bronze.

Contrats complets des colonnes, configuration NiFi détaillée, garanties et traçabilité avec le cahier des charges :
**[`ingestion/README.md`](ingestion/README.md)**.

---

*Données météo : Open-Meteo (CC BY 4.0) · Réseau routier : © OpenStreetMap contributors (ODbL).
Indicateur pédagogique : ce projet n'émet jamais d'avis officiel de circulation.*