# MeteoRoute Morocco — Vigie Météo-Routes

Plateforme Big Data de vigilance météo-routière au Maroc (EMSI, projet Big Data).
Architecture **Lambda + médaillon** : sources → **Bronze** → Silver → Gold, sur Delta Lake / MinIO,
avec Kafka, NiFi, Spark, Airflow, MLflow et Grafana dans Docker Compose.

| Pôle | Partie | Statut | Guide |
|---|---|---|---|
| R1 — Ingestion & flux | Sources → Bronze (archive, temps réel, OSM) | ✅ Prêt | ce fichier + [`ingestion/README.md`](ingestion/README.md) |
| R2 — Lakehouse & SIG | Bronze → Silver, qualité, jointure spatiale | ✅ Prêt | [`README_douaekouchih.md`](README_douaekouchih.md) |
| R3 — Analytique & ML | Gold, cube, 3 modèles MLlib | ✅ Prêt| voir le Readme Yasser Hadli
| R4 — Orchestration & supervision | Airflow, dashboard, Grafana | ✅ Prêt | voir le Readme sofia hazim|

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

# 4. Vérifier que tout est en place : doit afficher "531 passed" (57 R1 + 474 R2)
docker compose run --rm --no-deps -e "PYSPARK_SUBMIT_ARGS=--driver-memory 4g pyspark-shell" ingestion python3 -m pytest tests -q -p no:cacheprovider
```

---

## 3. Démarrage rapide pour un coéquipier (avec Airflow)

> **Important : chaque PC a ses propres données.** Les tables Bronze sont stockées dans les volumes
> Docker de la machine. En clonant le dépôt, vous récupérez le **code**, pas les données : votre MinIO
> est vide au départ, et il faut lancer l'ingestion chez vous. C'est rapide (environ 75 appels API et
> un téléchargement OSM), et c'est ce que demande le CDC : un projet reproductible sur un poste vierge.

Après l'installation (section 2) :

**1. Tout démarrer.** La première fois, comptez 15 à 20 minutes pour les téléchargements et les builds.

```powershell
docker compose --profile speed --profile batch --profile orchestration up -d --build
```

**2. Les flux batch avec Airflow.** Ouvrez http://localhost:8088 et connectez-vous avec `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD`.
Pour chaque DAG : activez l'interrupteur, puis **▶ Trigger DAG w/ config** → **Trigger**.

| DAG | Paramètres | Résultat |
|---|---|---|
| `bronze_meteo_archive` | `start_date` `2021-01-01`, `end_date` `2025-12-31`, `zone_ids` **vide** | Historique horaire des 15 villes en Bronze |
| `bronze_osm_roads` | `format` = `gpkg` | Routes du Maroc en Bronze |

Les deux cases de chaque DAG doivent passer au **vert** (vue *Graph*). Pendant la tâche Spark, le job
apparaît sur http://localhost:18080.

**3. Le flux temps réel.** Une seule commande, une seule fois :

```powershell
docker compose run --rm ingestion python3 -m ingestion.nifi.deploy_flow
```

Le flux NiFi est créé et démarré. Il collecte ensuite tout seul toutes les 30 minutes, y compris après un redémarrage du PC.

**4. Vérifier**

```powershell
docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" processing/batch/bronze_report.py
```

Les 3 tables doivent être remplies (voir la section 5).

| Flux | Comment le lancer |
|---|---|
| Archive Open-Meteo | Airflow, DAG `bronze_meteo_archive` |
| OSM Geofabrik | Airflow, DAG `bronze_osm_roads` |
| Forecast temps réel | `deploy_flow`, une fois, puis automatique |

---

## 4. Lancer les trois flux à la main (sans Airflow)

Toutes les commandes se lancent **depuis la racine du dépôt**.

### Flux 1 — Archive Open-Meteo (historique 2021–2025)

```powershell
docker compose run --rm ingestion python3 -m ingestion.open_meteo.collect_archive --start 2021-01-01 --end 2025-12-31
docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" processing/batch/meteo_archive_to_bronze.py
```

✅ **C'est bon si :**
- la collecte se termine par `'failed': 0` : un bloc par ville et par année, soit 15 villes × 5 ans = 75
  (les blocs déjà collectés apparaissent en `skipped`) ;
- Spark affiche `N réponse(s) ajoutée(s)`, N étant le nombre de blocs nouvellement collectés.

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
- Kafka UI (http://localhost:8090 → *Topics* → `meteo-maroc-live`) reçoit un message par ville (15 actuellement) ;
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

## 5. Vérifier que tout fonctionne

```powershell
docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" processing/batch/bronze_report.py
```

| Table Bronze | Résultat attendu |
|---|---|
| `meteo_archive_raw` | `rows_api_responses: 75` (15 villes × 5 ans), 15 zones, période 2021-01-01 → 2025-12-31, `sha256_mismatches: 0` |
| `meteo_forecast_raw` | au moins 5 lignes, avec `nifi/forecast` dans `by_collector_and_type` |
| `osm_roads_raw` | un snapshot avec son nombre de tronçons |

Le rapport est aussi enregistré dans MinIO (`bronze/_reports/`) : c'est la preuve d'ingestion pour la recette.

---

## 6. Commandes Docker par profil

Sans option, `docker compose up -d` ne démarre que le **cœur**. Les autres services sont rangés dans
des **profils**, pour ne lancer que ce dont on a besoin (CDC §9.3 : poste de 16 Go).

| Profil | Services | Ports (http://localhost:…) | Quand l'utiliser |
|---|---|---|---|
| *(aucun)* — cœur | `minio`, `minio-init`, `postgres` | 9001 (console MinIO), 9000 (API S3) | Toujours |
| `speed` | `kafka`, `kafka-init`, `kafka-ui`, `kafka-exporter`, `nifi`, `spark-streaming`, `spark-streaming-silver` | 8090 (Kafka UI), 8443 (NiFi, **https**), 4040 (Spark Bronze), 4041 (Spark Silver), 29092 (Kafka) | Voie temps réel |
| `batch` | `spark-master`, `spark-worker` | 18080 (Spark Master), 8081 (Worker) | Jobs Spark du cluster (requis par Airflow) |
| `orchestration` | `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `statsd-exporter` | 8088 (Airflow) | Airflow, **toujours avec `batch`** |
| `ml` | `mlflow` | 5500 (MLflow) | Suivi des modèles ML |
| `viz` | `dashboard` | 8501 (Streamlit) | Dashboard Vigie Météo-Routes |
| `monitoring` | `prometheus`, `grafana` | 9090 (Prometheus), 3000 (Grafana) | Supervision technique |
| `tools` | `ingestion` | — | Commandes ponctuelles et tests (`docker compose run`) |

### Cœur (MinIO + PostgreSQL)

```powershell
docker compose up -d                       # démarrer
docker compose ps                          # vérifier : minio et postgres "healthy"
docker compose logs minio-init             # doit finir par "MinIO pret"
```

### `speed` : voie temps réel

```powershell
docker compose --profile speed up -d --build                                   # tout le profil
docker compose --profile speed up -d --build kafka kafka-init kafka-ui spark-streaming   # sans NiFi
docker compose logs -f nifi                       # attendre "NiFi has started", puis Ctrl+C
docker compose logs -f spark-streaming            # doit afficher "meteo-maroc-live -> s3a://bronze/..."
docker compose run --rm ingestion python3 -m ingestion.nifi.deploy_flow   # créer le flux NiFi (une fois)
docker compose stop spark-streaming-silver nifi spark-streaming kafka-ui kafka-exporter kafka    # arrêter
```

### `batch` : cluster Spark

```powershell
docker compose --profile batch up -d --build
docker compose logs -f spark-worker               # doit s'enregistrer auprès du master
docker compose stop spark-worker spark-master
```

### `orchestration` : Airflow (avec `batch`)

```powershell
docker compose --profile batch --profile orchestration up -d --build
docker compose ps airflow-webserver airflow-scheduler    # attendre "(healthy)", environ 1 minute
docker compose logs -f airflow-scheduler
docker compose stop airflow-webserver airflow-scheduler statsd-exporter
```

### `ml` : MLflow

```powershell
docker compose --profile ml up -d --build
docker compose logs -f mlflow
docker compose stop mlflow
```

### `viz` : dashboard

```powershell
docker compose --profile viz up -d --build        # attend que dashboard/app.py existe
docker compose logs -f dashboard
docker compose stop dashboard
```

### `monitoring` : Prometheus + Grafana

```powershell
docker compose --profile monitoring up -d
docker compose stop prometheus grafana
```

### `tools` : conteneur d'outils (à la demande)

```powershell
docker compose --profile tools build ingestion                              # (re)construire l'image
docker compose run --rm --no-deps -e "PYSPARK_SUBMIT_ARGS=--driver-memory 4g pyspark-shell" ingestion python3 -m pytest tests -q -p no:cacheprovider    # tests
docker compose run --rm ingestion /opt/spark/bin/pyspark --master "local[2]"        # explorer les données
docker compose run --rm ingestion /opt/spark/bin/spark-sql --master "local[2]"      # requêtes SQL
```

### Tout le projet

```powershell
docker compose --profile "*" up -d --build                   # tout démarrer (environ 10 Go de RAM)
docker compose --profile "*" stop                            # tout arrêter (données conservées)
docker compose --profile "*" down                            # supprimer les conteneurs (données conservées)
docker compose --profile "*" pull --ignore-buildable         # télécharger les images publiques à l'avance
docker compose --profile "*" build                           # construire nos images à l'avance
```

> **Attention :** `docker compose down -v` supprime aussi les **volumes**, donc toutes les données
> (MinIO, PostgreSQL, Kafka, NiFi). Ne l'utilisez que pour repartir volontairement de zéro.

Pour activer des profils de façon permanente, ajoutez par exemple `COMPOSE_PROFILES=speed,batch,orchestration`
dans `.env`. `docker compose up -d` les démarre alors automatiquement.

| Situation | Commande |
|---|---|
| Développer l'ingestion | `docker compose --profile speed up -d` |
| Lancer les DAG Airflow | `docker compose --profile batch --profile orchestration up -d` |
| Travailler sur le ML | `docker compose --profile batch --profile orchestration --profile ml up -d` |
| Démo complète | `docker compose --profile speed --profile batch --profile orchestration --profile viz --profile monitoring up -d` |

---

## 7. Interfaces web

| Outil | Adresse | Connexion (voir `.env`) | À regarder |
|---|---|---|---|
| MinIO | http://localhost:9001 | `MINIO_ROOT_USER` / `MINIO_ROOT_PASSWORD` | Bucket `bronze` : `landing/` et les 3 tables |
| NiFi | **https**://localhost:8443/nifi | `NIFI_USERNAME` / `NIFI_PASSWORD` | Groupe *MeteoRoute Forecast* (accepter le certificat auto-signé) |
| Kafka UI | http://localhost:8090 | — | Topic `meteo-maroc-live` → *Messages* |
| Spark Streaming | http://localhost:4040 | — | Onglet *Structured Streaming* |
| Spark Streaming Silver | http://localhost:4041 | — | Transformation Forecast Bronze → Silver |
| Spark Master | http://localhost:18080 | — | Profil `batch` |
| Airflow | http://localhost:8088 | `AIRFLOW_ADMIN_USER` / `AIRFLOW_ADMIN_PASSWORD` | DAGs `bronze_meteo_archive`, `bronze_osm_roads`, `silver_meteo_archive`, `silver_osm_spatial` (profils `batch` + `orchestration`) |
| Grafana | http://localhost:3000 | `GRAFANA_ADMIN_USER` / `GRAFANA_ADMIN_PASSWORD` | Profil `monitoring` |

---

## 8. Au quotidien

```powershell
# Après un redémarrage du PC : relancer le cœur et la voie temps réel
docker compose up -d
docker compose --profile speed up -d

# Voir ce qui tourne
docker compose ps

# Arrêter la voie temps réel (les données restent dans MinIO)
docker compose stop spark-streaming-silver nifi spark-streaming kafka-ui kafka

# Tout arrêter
docker compose --profile "*" stop
```

Les données Bronze restent dans les volumes Docker. Il n'est **pas** nécessaire de refaire les flux 1 et 3 après un redémarrage.

**Déclencher une collecte NiFi tout de suite** : dans NiFi, double-cliquez sur *MeteoRoute Forecast*,
puis clic droit sur `1 - Zones pilotes` → **Run Once**.

**Changer la fréquence NiFi** : clic droit sur `1 - Zones pilotes` → *Stop* → *Configure* → onglet
*Scheduling* → *Run Schedule* (`30 min`, `15 min`…) → *Apply* → *Start*.
Évitez de descendre sous 15 min en usage normal : quota gratuit Open-Meteo, et des valeurs qui ne changent pas plus vite.

**Ajouter une ville** : ajoutez une ligne dans `config/zones.csv` (15 villes actuellement, dont 5 pilotes),
puis relancez le flux 1 : seules les nouvelles villes sont collectées. Mettez ensuite à jour la liste de NiFi :
`docker compose run --rm ingestion sh -c "python3 -m ingestion.nifi.export_zones_json > ingestion/nifi/zones_pilot.json"`,
puis collez le contenu de ce fichier dans *Custom Text* du processeur `1 - Zones pilotes` (après *Stop*, puis *Start*).

---

## 9. Plan B si NiFi ou l'API ne répondent pas

Le script Python publie dans Kafka le même format que NiFi :

```powershell
# Une collecte Forecast immédiate (un message par ville)
docker compose run --rm ingestion python3 -m ingestion.open_meteo.forecast_producer live --once

# Rejeu de vraies mesures historiques, sans API, 1 heure simulée par seconde (démo)
docker compose run --rm ingestion python3 -m ingestion.open_meteo.forecast_producer replay --start 2025-01-15T00:00 --hours 24 --speed-seconds 1
```

Les messages du rejeu sont marqués `data_type=replay` : ils ne se font jamais passer pour une prévision réelle.

---

## 10. Dépannage rapide

| Symptôme | Solution |
|---|---|
| `required variable ... is missing a value` | Le `.env` est absent ou incomplet : `copy .env.example .env`, puis compléter |
| `Bucket 'bronze' inaccessible` | `docker compose up -d`, puis `docker compose logs minio-init` |
| Des tests en `skipped` au lieu de `531 passed` | L'image n'est pas à jour : `docker compose --profile tools build ingestion` |
| Le téléchargement de NiFi semble bloqué | `Ctrl+C`, puis `docker pull apache/nifi:1.28.1` pour voir la progression, et relancer |
| La page NiFi ne s'ouvre pas | Attendre 2 à 3 minutes après le démarrage, et utiliser **https** |
| `Connexion refusée par NiFi` | Vérifier `NIFI_PASSWORD` dans `.env` (12 caractères minimum) |
| Kafka UI vide | Le flux NiFi est arrêté : clic droit sur le groupe → *Start* |
| `HTTP 429` pendant la collecte | Trop d'appels à l'API : attendre, puis relancer (les blocs réussis sont sautés) |
| `OutOfMemoryError` sur le job OSM | Remplacer `--driver-memory 2g` par `3g` |
| `Found orphan containers` | Avertissement sans gravité : `docker compose up -d --remove-orphans` |

---

## 11. Pour les autres pôles : ce que Bronze met à disposition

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

## 12. Contribution R2 — Lakehouse & SIG (Douae Kouchih)

Guide complet : **[`README_douaekouchih.md`](README_douaekouchih.md)**.

Après alimentation de Bronze, activer les DAGs `silver_meteo_archive` et `silver_osm_spatial` avant de déclencher les imports Bronze. Si Bronze existe déjà, déclencher les DAGs Silver manuellement. Le profil `speed` démarre aussi `spark-streaming-silver` (checkpoint persistant, attente de la table Bronze). Ne pas lancer simultanément un second job Forecast avec le même checkpoint.

| Table Delta | Chemin | Grain |
|---|---|---|
| Historique météo | `s3a://silver/meteo_hourly` | Zone × heure × type × modèle |
| Forecast | `s3a://silver/meteo_forecast` | Zone × instant valide × type × modèle × collecte × type d'observation |
| Routes | `s3a://silver/osm_roads` | Tronçon géométrique × snapshot |
| Buffers | `s3a://silver/zone_buffers` | Zone × rayon |
| Pont spatial | `s3a://gold/bridge_zone_road` | Zone × tronçon × snapshot × rayon |

Sur un poste de 16 Go, privilégier les profils nécessaires et arrêter le streaming pendant les traitements SIG lourds. Les commandes manuelles, contrats de données, rapports qualité et procédures de reprise sont détaillés dans le guide R2. Les données restent dans les volumes locaux ; elles ne sont pas transférées par Git.

Validation du 28 novembre 2026 : 657 360 observations historiques, 450 observations Forecast (trois collectes), 428 414 routes Silver et 139 167 associations Gold pour le snapshot testé et un rayon de 10 km. Suite globale : **531 tests réussis**, 1 avertissement, 525,34 s. Les volumes Forecast et OSM évoluent avec les collectes. Le rayon de 10 km est une hypothèse configurable, pas une résolution officielle de l'API. Le déclenchement automatique du DAG météo et l'exécution manuelle du DAG spatial sont validés ; le déclenchement automatique spatial et la reproduction intégrale sur poste vierge restent à vérifier.

---

## 13. Transfert R3 vers R4

Pour récupérer le code publié sans fusionner dans `main` :

```bash
git fetch origin
git switch --track origin/feature/r3-analytics-ml
```

Si la branche locale existe déjà, utiliser `git switch feature/r3-analytics-ml`,
puis `git pull --ff-only`. Git ne transfère pas les données Delta : demander les
archives R3 séparément et suivre leur `README_R4.md` pour restaurer les tables
dans un stockage MinIO adapté, sans écraser de données existantes.

Après restauration, le [contrat R4](machine_learning/inference/CONTRAT_R4.md)
indique les chemins Gold, les `run_id` validés, les filtres et les exemples de
lecture Spark SQL. Le [rapport R3](analytics/RAPPORT_R3_FINAL.md) présente les
résultats et les limites de la simulation historique. Le réseau OSM de 2026 est
projeté sur 2025 : une exposition ne signifie pas une route fermée.

---

*Données météo : Open-Meteo (CC BY 4.0) · Réseau routier : © OpenStreetMap contributors (ODbL).
Indicateur pédagogique : ce projet n'émet jamais d'avis officiel de circulation.*
