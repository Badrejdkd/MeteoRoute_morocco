# MeteoRoute Morocco — Contribution R2 : Lakehouse & SIG

**Auteur :** Douae Kouchih
**Équipe :** Yasser Hadli, Badre El Mouden, Douae Kouchih, Hazime Sofia
**Formation :** 5e année Ingénierie IA & Data Science — EMSI
**Date :** 28 novembre 2026
**Branche :** `feature/r2-lakehouse-sig`
**Statut :** validation technique terminée, publication Git à effectuer.

## 1. Rôle et objectifs

Le cahier des charges (§9.1) confie à R2 MinIO/Delta, Bronze–Silver, Great Expectations (GX), import OSM et jointure spatiale. Les preuves attendues sont les tables propres, la documentation GX et les tests SIG. R1 fournit les données brutes ; R2 les rend exploitables par R3 (analytique et ML) et R4 (supervision et visualisation).

Le projet estime une exposition potentielle des routes à des précipitations intenses ou à des rafales, pas une fermeture réelle ni un avis officiel de circulation. La prédiction à t+1 à t+3 h relève de R3, non de cette contribution.

## 2. Architecture et fichiers livrés

| Entrée Bronze | Traitement R2 | Sortie Delta |
|---|---|---|
| meteo_archive_raw | Spark batch, GX | silver/meteo_hourly |
| meteo_forecast_raw | Structured Streaming, GX | silver/meteo_forecast |
| osm_roads_raw | Spark + Shapely/PyProj, GX | silver/osm_roads |
| config/zones.csv | Buffers AEQD | silver/zone_buffers |
| Routes + buffers Silver | STRtree + intersection | gold/bridge_zone_road |

Les tables sont accessibles via s3a:// suivi du chemin indiqué. Les données Bronze ne sont jamais modifiées. MinIO héberge les tables, checkpoints, rapports et quarantaines. Spark 3.5.5, Delta 3.3.2, GX 1.25.0, GeoPandas 1.1.4, Shapely 2.1.1, PyProj 3.7.1 et Airflow 2.11 sont utilisés. Les dépendances GX et PyProj sont ajoutées à requirements-dev.txt.

- processing/batch/meteo_archive_to_silver.py et osm_roads_to_silver.py : traitements batch.
- processing/streaming/meteo_forecast_to_silver.py : flux continu et mode available-now.
- quality/meteo_expectations.py, osm_expectations.py, quarantine.py : règles et rejets.
- spatial/build_zone_buffers.py, build_bridge_zone_road.py : géométrie et jointure.
- orchestration/airflow/dags/silver_lakehouse.py : deux DAGs R2.
- docker-compose.yml : service spark-streaming-silver et connexion spark_local.
- tests/unit/ : huit nouveaux fichiers R2 ; tests/integration/test_r2_delta.py : intégration Delta.

## 3. Historique météo : Bronze vers Silver

75 réponses API (15 zones × 5 années) sont dépliées par arrays_zip et inline. Le pipeline vérifie JSON, SHA-256, métadonnées, unités, UTC, longueur des tableaux et séquence horaire. Les lignes sont contrôlées individuellement : zone connue, timestamp aligné, valeurs présentes et finies, humidité 0–100 %, pluie, vent et rafales non négatifs.

La clé métier est (zone_id, valid_time_utc, data_type, source_model). En cas de doublon, la collecte la plus récente est privilégiée, puis le hash et landing_object départagent les égalités. Delta MERGE ne remplace que les versions prioritaires. La couverture 2021–2025 est obligatoire pour les 15 zones : 43 824 heures par zone, 657 360 au total (2024 bissextile). Un échec de couverture ou de GX bloque la publication.

Résultat réel : 75 blocs valides, 657 360 lignes valides, 0 rejet, 0 doublon, 29/29 attentes GX. Le rejeu a conservé 657 360 lignes, sans insertion ni mise à jour métier.

## 4. Forecast : streaming et révisions

NiFi collecte toutes les 30 minutes ; Kafka transporte les réponses et Spark R1 écrit Bronze. R2 lit la table Delta en streaming, traite chaque micro-batch avec foreachBatch, valide, met en quarantaine, déduplique, exécute GX puis publie via MERGE. Chaque réponse observée contient neuf heures et une situation courante distincte.

Clé métier : (zone_id, valid_time_utc, data_type, source_model, fetched_at_utc, observation_type). La date de collecte est conservée pour ne pas écraser les révisions. Le type temporal_type distingue current, past_hourly et future_forecast. lead_time_hours = (valid_time_utc − fetched_at_utc)/3600 en secondes. fetched_at_utc est un proxy de disponibilité, pas l'heure officielle d'émission du modèle. past_hourly n'est pas une vérité historique ; replay est rejeté du flux Silver réel.

Checkpoint : s3a://silver/_checkpoints/meteo_forecast. Le redémarrage reprend les offsets Delta. La table Bronze est attendue au démarrage (300 s par défaut, vérification toutes les 10 s, arguments --bronze-wait-timeout et --bronze-wait-interval). Les exceptions remontées par Delta ne sont pas masquées. Le délai ne borne pas un appel réseau bloqué.

Résultat réel : 3 collectes, 45 réponses Bronze, 450 observations Silver distinctes : 180 past_hourly, 225 future_forecast, 45 current ; 15 zones, 0 doublon, 29/29 GX par lot. Deux micro-batchs continus ont duré environ 110 et 122 s : le trigger de 1 minute n'est pas une garantie de latence, mais la cadence de collecte de 30 min a été suivie.

## 5. Routes OSM : sélection et normalisation

Snapshot Geofabrik du 26/11/2026 : 879 447 tronçons Bronze. R2 conserve motorway, trunk, primary, secondary, tertiary et leurs links, ainsi que residential, unclassified et living_street (groupe local). Les autres classes, dont track, service et voies piétonnes, sont hors périmètre choisi ; ce ne sont pas des rejets qualité.

Les métadonnées, identifiants, hash, CRS et WKB sont contrôlés. Les géométries doivent être linéaires, valides, non vides, à coordonnées finies et longueur positive. Le CRS source CRS84 est normalisé en EPSG:4326, avec ordre longitude/latitude explicite. Les longueurs sont géodésiques WGS84 (PyProj Geod), pas des degrés convertis arbitrairement.

Clé : (snapshot_sha256, osm_id, geometry_sha256), hash de la géométrie WKB source. road_segment_id est dérivé de osm_id et de ce hash ; il reste stable si ces éléments restent identiques, mais peut changer si la géométrie change. Les snapshots sont conservés, MERGE insert-only.

Résultats : 428 414 routes retenues, 451 033 hors périmètre, 0 rejet et 0 doublon, 50/50 GX. Toutes les géométries retenues sont des LineString. Longueur totale : 206 228,292 km. Le rejeu conserve le même effectif. Un tronçon très long (296,765 km) a été conservé car valide ; la jointure utilise uniquement sa portion intersectée.

## 6. Buffers et jointure spatiale Gold

Les 15 centres de config/zones.csv sont entourés de buffers de 10 km, construits dans une projection azimutale équidistante locale (AEQD), puis reprojetés en EPSG:4326. Le rayon est une hypothèse opérationnelle configurable, pas la résolution officielle Open-Meteo. Des essais isolés à 5, 10 et 15 km ont produit 45 buffers ; la production reste à 10 km. Les 15 polygones de production sont valides ; erreur de rayon aux sommets < 3 × 10⁻⁹ m et erreur d'aire maximale ≈ 0,0101 %.

La jointure sélectionne le dernier snapshot routier, diffuse les 15 buffers et construit un index STRtree par partition Spark. Pour chaque route candidate, Shapely calcule l'intersection ; les contacts ponctuels sont exclus. PyProj mesure la longueur intersectée. coverage_ratio = intersection_length_m / road_length_m (borné à 1 pour les faibles écarts numériques). La clé Gold est (zone_id, road_segment_id, snapshot_sha256, buffer_radius_km). Le MERGE met à jour et supprime uniquement dans les périmètres explicitement recalculés (snapshot, rayon, zone), sans effacer les autres périmètres.

Résultat : 139 167 associations, 15 zones, 139 167 routes distinctes, 23 787,570 km intersectés, 137 879 ratios exactement égaux à 1 et 1 288 partiels. Aucun orphelin ni doublon détecté. 139 082 LineString et 85 MultiLineString. Les rejeux ne changent pas les lignes métier ; Delta peut réécrire physiquement des fichiers.

## 7. Résultats géographiques par zone

| Zone | Associations | Longueur intersectée (km) |
|---|---:|---:|
| CAS | 27 166 | 4 072,478 |
| RAK | 16 493 | 2 837,510 |
| RBA | 14 940 | 2 287,216 |
| TNG | 13 783 | 2 173,054 |
| FES | 12 190 | 2 258,597 |
| OUD | 12 107 | 2 046,005 |
| MEK | 10 319 | 1 882,634 |
| AGA | 10 299 | 1 571,774 |
| TET | 6 742 | 1 254,589 |
| BEM | 4 088 | 930,779 |
| EUN | 3 966 | 795,184 |
| OZZ | 2 380 | 549,149 |
| ERH | 2 094 | 530,698 |
| AHU | 1 806 | 345,319 |
| IFR | 794 | 252,584 |
| Total | 139 167 | 23 787,570 |

Ces valeurs décrivent les intersections géométriques du snapshot testé, non des kilomètres de routes dangereuses. Les résultats peuvent varier avec le snapshot, le rayon et la configuration des zones.

## 8. Contrats pour R3 et R4

Toutes les tables sont Delta. Lire avec spark.read.format("delta").load("s3a://silver/meteo_hourly") par exemple.

| Table | Grain et clé |
|---|---|
| meteo_hourly | Zone × heure × type × modèle |
| meteo_forecast | Même grain + collecte + type d'observation |
| osm_roads | Snapshot × osm_id × hash géométrie |
| zone_buffers | Zone × rayon |
| bridge_zone_road | Zone × segment × snapshot × rayon |

Météo : zone_id, valid_time_utc, fetched_at_utc, data_type, source_model, temperature_c, relative_humidity_pct, precipitation_mm, weather_code, wind_speed_kmh, wind_gusts_kmh, quality_status. Historique : landing_object, payload_sha256, silver_ingested_at_utc, silver_job. Forecast : observation_type, temporal_type, interval_seconds, lead_time_hours, collector, payload_sha256, kafka_topic, kafka_partition, kafka_offset, bronze_ingested_at_utc, silver_ingested_at_utc, silver_job.

Routes : road_segment_id, osm_id, snapshot_date, snapshot_sha256, geometry_sha256, code, fclass, road_class_group, name, ref, oneway, maxspeed, layer, bridge, tunnel, geometry_wkb, geometry_crs, source_geometry_crs, geometry_type, length_m, min_lon, min_lat, max_lon, max_lat, quality_status, source_url, source_format, source_file, layer_name, license, attribution, downloaded_at_utc, run_id, bronze_ingested_at_utc, silver_ingested_at_utc, silver_job.

Buffers : zone_id, zone_name, latitude, longitude, region, climate_group, pilot, buffer_radius_km, buffer_method, geometry_wkb, geometry_crs, geometry_type, min_lon, min_lat, max_lon, max_lat, expected_radius_m, min_radius_m, max_radius_m, avg_radius_m, max_radius_error_m, area_km2, theoretical_area_km2, area_error_pct, perimeter_km, vertex_count, quality_status, silver_ingested_at_utc, silver_job.

Gold : zone_id, zone_name, road_segment_id, osm_id, snapshot_date, snapshot_sha256, buffer_radius_km, pilot, fclass, road_class_group, road_name, road_ref, road_length_m, intersection_length_m, coverage_ratio, intersection_wkb, geometry_type, geometry_crs, quality_status, license, attribution, gold_ingested_at_utc, gold_job.

R3 : utiliser meteo_hourly pour l'apprentissage historique ; respecter la disponibilité des données pour éviter les fuites temporelles. Le CDC prévoit train 2021–2023, validation 2024, test 2025 et embargo 3 h. Pour l'inférence, sélectionner les révisions disponibles à la date de décision et les heures futures ; joindre sur zone_id à Gold en filtrant un snapshot et un rayon. R4 : afficher intersection_wkb en longitude/latitude, conserver les attributions et distinguer exposition potentielle et état réel de circulation.

## 9. Qualité, traçabilité et preuves

GX : 29 attentes météo (12 colonnes requises, non-nullité et contraintes métier), 50 attentes OSM. Les contrôles Spark précèdent GX. Les rejets sont écrits dans quarantine/meteo_archive/{blocks,rows}, quarantine/meteo_forecast/{blocks,rows}, quarantine/osm_roads/{metadata,geometry}. rejection_reason explique le rejet ; rejection_id est une empreinte déterministe permettant un MERGE insert-only. Les tests synthétiques ont confirmé la conservation de 5 rejets archive, 6 Forecast et 4+5 OSM sans duplication au rejeu.

Rapports JSON : silver/_reports/meteo_archive, silver/_reports/meteo_forecast, silver/_reports/osm_roads, gold/_reports/bridge_zone_road. Ils contiennent les compteurs, statistiques et résultats qualité. Les buffers ont des contrôles et logs, mais pas de rapport qualité JSON dédié.

Exemples de preuves réelles (28/11/2026) :
- Archive : quality_20261128T210523Z_bd2f18c0.json (déclenchement Dataset).
- Forecast : quality_batch_2_20261128T215100Z_12b5d962.json.
- OSM : quality_20261128T203959Z_472a9b80.json.
- Gold : quality_20261128T204723Z_3cc211c0.json.

Les rapports et tables sont dans MinIO local, pas dans Git. Les noms ci-dessus sont ceux de la recette effectuée, pas des fichiers livrés avec le dépôt.

## 10. Reproduire le travail sur un autre poste

Depuis la racine du dépôt, récupérer la branche R2 (ou main après fusion). Suivre le README principal R1 pour créer .env, construire l'image et alimenter Bronze. Chaque PC possède ses propres volumes ; aucun besoin de refaire les manipulations de développement ou les tests synthétiques manuels.

```powershell
git fetch origin
git switch feature/r2-lakehouse-sig
# Si la branche est déjà fusionnée : git switch main puis git pull
# Après configuration de .env selon README.md :
docker compose --profile tools build ingestion
docker compose up -d
```

Voie batch manuelle, après ingestion Bronze (README.md §4) :
```powershell
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g processing/batch/meteo_archive_to_silver.py
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 4g --conf spark.sql.shuffle.partitions=32 --conf spark.memory.storageFraction=0.2 processing/batch/osm_roads_to_silver.py
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g spatial/build_zone_buffers.py
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 4g --conf spark.sql.shuffle.partitions=32 --conf spark.memory.storageFraction=0.2 spatial/build_bridge_zone_road.py
```

Voie continue :
```powershell
docker compose --profile speed up -d --build
docker compose run --rm --no-deps ingestion python3 -m ingestion.nifi.deploy_flow
docker compose logs -f spark-streaming-silver
```
Ne déployer NiFi qu'une fois ; si le groupe existe, vérifier qu'il tourne. UI Bronze : localhost:4040 ; Silver : localhost:4041 ; MinIO : localhost:9001 ; Kafka UI : localhost:8090. Pour un traitement ponctuel Forecast, arrêter le service Silver avant d'utiliser le même checkpoint :
```powershell
docker compose --profile speed stop spark-streaming-silver
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g processing/streaming/meteo_forecast_to_silver.py --available-now
```
Sur un poste 16 Go, privilégier les profils successifs. Arrêter la voie speed avant les traitements SIG lourds. Ne jamais lancer down -v sauf remise à zéro volontaire.

## 11. Orchestration Airflow

```powershell
docker compose --profile batch --profile orchestration up -d --build
```
Airflow : http://localhost:8088. Activer les DAGs R2 avant de déclencher les DAGs Bronze. Les Dataset URI relient les producteurs et consommateurs : bronze_meteo_archive → silver_meteo_archive ; bronze_osm_roads → silver_osm_spatial (OSM Silver → buffers → bridge Gold). Les DAGs peuvent aussi être déclenchés manuellement si Bronze est déjà présent. Le streaming est géré par Docker, pas par un DAG batch.

La connexion spark_default est utilisée pour l'historique ; spark_local (local[2]) est déclarée dans Docker Compose pour le SIG, sans création manuelle dans la base Airflow. OSM et bridge disposent de 4 Go driver, buffers 2 Go. La recette a confirmé le DAG historique manuel et son déclenchement automatique Dataset (6 min 31 s), ainsi que le DAG spatial manuel complet (15 min 38 s). Le déclenchement automatique spatial n'a pas été testé séparément. La connexion spark_local via variable d'environnement a été vérifiée indépendamment de la base.

## 12. Tests et difficultés rencontrées

| Suite R2 | Tests réussis |
|---|---:|
| test_meteo_archive_silver.py | 29 |
| test_meteo_forecast_silver.py | 40 |
| test_osm_roads_silver.py | 69 |
| test_zone_buffers.py | 68 |
| test_bridge_zone_road.py | 83 |
| test_quality_r2.py | 117 |
| test_quality_gate_r2.py | 10 |
| test_forecast_startup.py | 16 |
| test_r2_delta.py | 42 |
| Total R2 | 474 |
| R1 (régression) | 57 |
| Total global | 531 |

```powershell
docker compose run --rm --no-deps -e "PYSPARK_SUBMIT_ARGS=--driver-memory 4g pyspark-shell" ingestion python3 -m pytest tests -q -p no:cacheprovider
```
Résultat réel final : 531 passed, 1 warning in 525.34s (0:08:45), le 28/11/2026. Warning distutils de PySpark non bloquant. Les tests couvrent les transformations, les règles GX, les géométries, les MERGE, la quarantaine, le blocage de publication (mocks) et l'attente Bronze (mocks + deux essais réels).

| Difficulté | Solution retenue |
|---|---|
| GX DataContextRequiredError | Contexte éphémère explicite |
| JSON null interprété comme struct vide | _corrupt_record et contrôle du payload |
| UDF CRS non sérialisable | Cache manuel et import explicite dans worker |
| OOM Spark sur OSM/SIG | Driver 4g, shuffle 32, storageFraction 0.2, mode local pour SIG |
| Démarrage Silver avant Bronze | Attente bornée et redémarrage Docker |
| Connexion Airflow manuelle | AIRFLOW_CONN_SPARK_LOCAL dans Compose |

Les essais réels de démarrage ont confirmé un timeout de 15 s avec code 1 sur un chemin absent, puis un démarrage normal avec code 0 et checkpoint existant. Le test complet sur volumes vierges n'a pas été exécuté.

## 13. Limites et transmission

Le traitement historique exige actuellement la période complète 2021–2025 ; il ne s'agit pas d'un chargement incrémental historique générique. Le rayon de 10 km est une approximation spatiale, et les routes exclues ne sont pas couvertes. La météo ponctuelle ne prouve pas un danger sur chaque tronçon. Les révisions Forecast ne disposent pas de l'heure officielle d'émission du modèle. Les micro-batchs peuvent dépasser le trigger de 1 min. Le nettoyage explicite du broadcast spatial et un rapport dédié aux buffers restent des améliorations possibles. Le monitoring Prometheus dédié R2 et la visualisation finale relèvent de la suite du projet. Le push et la fusion Git restent à effectuer au moment de ce rapport.

Sources : cahier des charges MeteoRoute Morocco v2.1, rapport R1 de Badre El Mouden (27/11/2026), README principal et journaux/tests R2 du 28/11/2026. Données Open-Meteo (CC BY 4.0), © OpenStreetMap contributors (ODbL), extrait Geofabrik. Projet pédagogique EMSI.
