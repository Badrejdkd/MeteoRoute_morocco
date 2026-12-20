# Catalogue des données — MeteoRoute Morocco

Ce catalogue recense toutes les tables du lakehouse (CDC §8.1) : chemin, couche, grain, pôle
propriétaire, source, licence et contrat. Il complète les contrats détaillés publiés par chaque pôle :
[`ingestion/README.md`](../ingestion/README.md) (Bronze), [`README_douaekouchih.md`](../README_douaekouchih.md)
(Silver et SIG), [`analytics/ROAD_VIGILANCE_SPEC.md`](../analytics/ROAD_VIGILANCE_SPEC.md) et
[`machine_learning/inference/CONTRAT_R4.md`](../machine_learning/inference/CONTRAT_R4.md) (Gold).

Toutes les tables sont au format **Delta Lake** sur le stockage S3 local (Silo, fork de MinIO),
horodatées en **UTC**. Aucune ne contient de donnée personnelle (voir [`note_rgpd.md`](note_rgpd.md)).

## Sources

| Source | Fournisseur | Format | Licence | Attribution obligatoire |
|---|---|---|---|---|
| S1 — Historique (archive) | Open-Meteo, `archive-api.open-meteo.com` | JSON | CC BY 4.0 | « Données météo : Open-Meteo.com » |
| S1 — Prévisions (Forecast) | Open-Meteo, `api.open-meteo.com` | JSON via NiFi → Kafka | CC BY 4.0 | « Données météo : Open-Meteo.com » |
| S2 — Réseau routier | OpenStreetMap via Geofabrik (`morocco-latest-free.gpkg.zip`) | GeoPackage | ODbL 1.0 | « © contributeurs OpenStreetMap » |
| Référentiel des zones | Projet, `config/zones.csv` (15 villes) | CSV | Interne | — |

## Buckets et comptes d'accès

| Bucket | Contenu | Écriture | Lecture |
|---|---|---|---|
| `bronze` | Zone d'atterrissage `landing/`, tables brutes, rapports d'ingestion | Compte `lakehouse-rw` | Compte `lakehouse-rw` |
| `silver` | Tables nettoyées, checkpoints du streaming, rapports qualité | Compte `lakehouse-rw` | Compte `lakehouse-rw` |
| `quarantine` | Lots et lignes rejetés par les contrôles qualité | Compte `lakehouse-rw` | Compte `lakehouse-rw` |
| `gold` | Modèle en étoile, KPI, cube, ML, vigilance, rapports | Compte `lakehouse-rw` | `lakehouse-rw` et `dashboard-ro` (politique `dashboard-gold-read`, lecture seule) |
| `mlflow` | Artefacts des expériences MLflow | Service `mlflow` | Service `mlflow` |

Les identifiants sont définis dans `.env` (jamais versionné). Le compte `dashboard-ro` n'a accès qu'au
bucket `gold`, en lecture seule (`s3:GetObject`, `s3:ListBucket`).

## Couche Bronze — données brutes (pôle R1)

Tables en ajout seul (`delta.appendOnly=true`) : rien n'est modifié ni supprimé.

| Table | Grain | Contenu | Clé / garanties |
|---|---|---|---|
| `s3a://bronze/meteo_archive_raw` | 1 réponse API (zone × bloc de période) | `payload_json` horaire 2021–2025, 6 variables | Empreinte SHA-256 du fichier d'atterrissage, collecte idempotente |
| `s3a://bronze/meteo_forecast_raw` | 1 message Kafka (zone × collecte) | Situation actuelle et prévisions ; `data_type` = `forecast` ou `replay` | Topic, partition et offset Kafka conservés |
| `s3a://bronze/osm_roads_raw` | 1 tronçon OSM × snapshot | `fclass`, `geometry_wkb` (EPSG:4326) | Date et SHA-256 du snapshot Geofabrik |
| `s3a://bronze/landing/…` | Fichier reçu | Fichiers d'origine + manifestes | Preuve d'ingestion (CDC §1.4) |
| `s3a://bronze/_reports/` | Rapport | Comptages et empreintes par table | Produit par `processing/batch/bronze_report.py` |

## Couche Silver — données nettoyées et conformes (pôle R2)

Contrôles Great Expectations à l'entrée (29 attentes météo, 50 attentes OSM) ; tout rejet part en quarantaine.

| Table | Grain | Traitement | Contrat |
|---|---|---|---|
| `s3a://silver/meteo_hourly` | Zone × heure × type × modèle | Dépliage JSON, typage, unités, dédoublonnage | `data_type = historical` uniquement |
| `s3a://silver/meteo_forecast` | Zone × instant valide × type × modèle × collecte × type d'observation | Structured Streaming, révisions conservées | `fetched_at_utc` distingue les révisions |
| `s3a://silver/osm_roads` | Tronçon géométrique × snapshot | Sélection des classes routières, géométries valides | Snapshot daté et identifié par SHA-256 |
| `s3a://silver/zone_buffers` | Zone × rayon | Zones tampons de 10 km (projection AEQD locale) | Rayon configurable, hypothèse documentée |
| `s3a://quarantine/meteo_archive`, `meteo_forecast`, `osm_roads` | Lot ou ligne rejetés | Motif `rejection_reason`, identifiant déterministe | MERGE en insertion seule, sans doublon au rejeu |
| `s3a://silver/_reports/…` | Exécution | Compteurs et résultats Great Expectations | Un rapport JSON par lot |

## Couche Gold — données de restitution (pôles R2, R3, R4)

| Table | Grain | Pôle | Contenu |
|---|---|---|---|
| `s3a://gold/bridge_zone_road` | Zone × tronçon × snapshot × rayon | R2 | Pont spatial zones ↔ routes |
| `s3a://gold/dim_zone` | Zone | R3 | 15 villes, région, groupe climatique, zone pilote |
| `s3a://gold/dim_date` | Date | R3 | Année, trimestre, mois, jour, jour de semaine |
| `s3a://gold/fact_meteo_hourly` | Zone × heure × type × modèle (+ collecte pour le Forecast) | R3 | Fait horaire : historique (`historical`) et, avec `--forecast-table`, prévisions futures (`forecast`) |
| `s3a://gold/kpi_meteo_period` | Run × zone × période | R3 | KPI pluie et rafales par jour et par mois |
| `s3a://gold/cube_meteo_monthly` | Run × `grouping_id` × dimensions | R3 | Cube Spark SQL (GROUPING SETS / ROLLUP / CUBE) |
| `s3a://gold/ml_r37d3_train_validation_20261207` | Zone × heure de décision | R3 | Jeu d'entraînement et de validation (2021–2024) |
| `s3a://gold/r37d6/staging/r37d6_20261207_01/model` | Modèle | R3 | Pipeline GBT gelé (seuil 0,3) |
| `s3a://gold/fact_vigilance` | Run × zone × heure de décision | R3 | Probabilité, classe prédite, seuil |
| `s3a://gold/fact_vigilance_manifest` | Run | R3 | Statut de publication (`complete` obligatoire avant lecture) |
| `s3a://gold/kpi_vigilance_road/<run>/{zone,period,manifest}` | Run × zone × période | R3 | Exposition potentielle des segments routiers |
| `s3a://gold/r4-handoff-…/gold/…` | Identique aux tables source | R4 | Copies restaurées depuis les archives de transfert, lues par le dashboard |

Règles de lecture communes : filtrer un seul `run_id`, vérifier le manifeste `complete`, un seul
`grouping_id` pour le cube, un seul type de période pour les KPI.

## Lignage

```
Open-Meteo archive ─► bronze/landing ─► bronze/meteo_archive_raw ─► silver/meteo_hourly ──┐
Open-Meteo Forecast ─► NiFi ─► Kafka ─► bronze/meteo_forecast_raw ─► silver/meteo_forecast ┤
                                                                                           ├─► gold/dim_date, gold/fact_meteo_hourly
config/zones.csv ─────────────────────────────────────────────────────────────────────────┤─► gold/dim_zone
                                                                                           │
gold/fact_meteo_hourly ─► gold/kpi_meteo_period, gold/cube_meteo_monthly
gold/fact_meteo_hourly ─► jeu ML ─► modèle GBT ─► gold/fact_vigilance (+ manifeste)
Geofabrik ─► bronze/landing ─► bronze/osm_roads_raw ─► silver/osm_roads ─┐
config/zones.csv ─► silver/zone_buffers ──────────────────────────────────┴─► gold/bridge_zone_road
gold/fact_vigilance + gold/bridge_zone_road ─► gold/kpi_vigilance_road ─► dashboard Streamlit
```

Le lignage d'exécution est tracé par Airflow (Datasets : `bronze_* → silver_* → gold_analytics`), par
l'historique Delta (`DESCRIBE HISTORY`) et par les colonnes de provenance (`fetched_at_utc`,
`*_ingested_at_utc`, `run_id`, `gold_job`).

## Conservation

| Données | Durée |
|---|---|
| Kafka `meteo-maroc-live` (3 partitions) et `meteo-maroc-live-dlq` | 7 jours (`retention.ms=604800000`) |
| Tables Delta | Tant que le volume Docker `minio_data` est conservé ; l'historique Delta sert de journal d'audit |
| Métriques Prometheus | 7 jours |
