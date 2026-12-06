# R3 — Analytics & Machine Learning

R3 construit les dimensions, le fait météo, les KPI et le cube Spark SQL Gold. Les trois modèles MLlib (LogisticRegression, RandomForestClassifier, GBTClassifier), leur évaluation et MLflow relèvent des étapes suivantes ; aucun entraînement n'est lancé ici.

## Sources et contrats R2

- `s3a://silver/meteo_hourly` : réanalyses `historical`, clé `(zone_id, valid_time_utc, data_type, source_model)`. Les colonnes météo et la provenance Silver sont conservées.
- `s3a://silver/meteo_forecast` : optionnel, uniquement `forecast`, `hourly`, `future_forecast`. La clé ajoute `fetched_at_utc` et `observation_type` : chaque collecte reste une révision distincte. `fetched_at_utc` est un proxy de disponibilité, pas l'heure officielle d'émission. `current`, `past_hourly` et `replay` ne sont pas des faits historiques.
- `config/zones.csv` : référentiel validé par `common.zones.load_zones`, également utilisé par R2. `s3a://gold/bridge_zone_road` existe déjà ; joindre par `zone_id` en choisissant explicitement un snapshot et un rayon pour éviter de multiplier les lignes.

## Tables

- `s3a://gold/dim_zone` : une ligne par `zone_id`, coordonnées, nom, région, groupe climatique et indicateur pilote du référentiel courant. Ce n'est pas une dimension historisée.
- `s3a://gold/dim_date` : une ligne par `date_key` de type date UTC, issue des heures présentes dans les sources choisies. `day_of_week` suit Spark : dimanche = 1, samedi = 7.
- `s3a://gold/fact_meteo_hourly` : une ligne par clé météo Silver historique ou par clé de révision future ; `date_key` et `zone_id` référencent les dimensions. `data_type` distingue les deux populations. Les colonnes spécifiques à chaque source sont nulles pour l'autre source ; les champs météorologiques et clés restent obligatoires. Les noms et unités des variables sont inchangés.

Les contrôles refusent les clés nulles ou dupliquées, les valeurs critiques absentes, les heures non alignées et les zones ou dates sans dimension. Les jobs forcent UTC. Les MERGE Delta mettent à jour les lignes modifiées et ajoutent les nouvelles sans suppression ; l'horodatage Gold ne change pas lors d'un rejeu sans changement métier. Les tables ne sont pas publiées atomiquement ensemble ; relancer les dimensions puis le fait après tout échec. Une suppression ou correction de périmètre en Silver n'efface pas automatiquement une ligne Gold. Ne pas exécuter deux rédacteurs concurrents sur les mêmes tables.

## Exécution

Prérequis : image `ingestion` du dépôt déjà construite, configuration `.env`, MinIO accessible et tables Silver alimentées. Depuis la racine du dépôt, avec le cœur déjà disponible :

```powershell
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" analytics/build_dimensions.py
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" analytics/build_facts.py
```

Pour inclure également les prévisions futures, utiliser le même argument sur les deux jobs, dans cet ordre :

```powershell
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" analytics/build_dimensions.py --forecast-table s3a://silver/meteo_forecast
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" analytics/build_facts.py --forecast-table s3a://silver/meteo_forecast
```

Les chemins peuvent être surchargés par `--archive-table`, `--forecast-table`, `--zone-table`, `--date-table` et, pour le fait, `--fact-table`. Les dimensions doivent être actualisées avant chaque construction du fait, notamment lors de l'arrivée de nouvelles dates de prévision. Il faut conserver les mêmes chemins et sources pour les deux jobs. Les prévisions déjà publiées ne sont pas supprimées quand l'option est omise ; filtrer `data_type` lors des analyses.

## Vérification

`python -m pytest tests/unit/test_gold_utils_unit.py -q -p no:cacheprovider` teste l'orchestration des écritures avec des doublures ; il ne démarre pas de session Spark et ne valide pas Delta. `tests/unit/test_gold_meteo.py` utilise une session Spark locale et des données synthétiques en mémoire ; il ne requiert ni MinIO ni Delta. Exécuter ces transformations avec la version Spark du projet. Les tests des créations et rejeux Delta, puis la lecture et l'écriture sur MinIO avec des données réelles, restent nécessaires pour valider l'intégration.

Sous Windows, un environnement Python 3.11 dédié et situé dans un chemin court permet de limiter les problèmes de longueur de chemin. Dans une session PowerShell, sans modifier les variables système :

```powershell
$r3Env = Join-Path $env:USERPROFILE 'meteoroute-r3-venv'
python -m venv $r3Env
& (Join-Path $r3Env 'Scripts/python.exe') -m pip install --no-compile pyspark==3.5.5 delta-spark==3.3.2 pytest==8.3.5
$env:SPARK_HOME = Join-Path $r3Env 'Lib/site-packages/pyspark'
$env:PYSPARK_PYTHON = Join-Path $r3Env 'Scripts/python.exe'
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PYSPARK_SUBMIT_ARGS = '--driver-memory 2g pyspark-shell'
& $env:PYSPARK_PYTHON -m pytest tests/unit/test_gold_meteo.py tests/unit/test_gold_utils_unit.py -q -p no:cacheprovider
```

Les variables ci-dessus ne concernent que la session PowerShell et ses processus enfants. Le paquet Python `delta-spark` ne suffit pas à lui seul : l'exécution Delta exige aussi les JAR Delta compatibles et, sous Windows, les bibliothèques natives Hadoop adaptées pour le système de fichiers local. L'image Spark du projet fournit les JAR Delta et utilise Linux ; elle évite cette dépendance native Windows. Les tests locaux des transformations ne valident pas l'accès MinIO.

## R3.2 — KPI et cube historique

`build_kpis.py` et `cube_spark_sql.py` lisent le fait et vérifient ses références aux deux dimensions. Ils forcent UTC et sélectionnent exclusivement `data_type=historical` et un seul modèle (`--model`, `best_match` par défaut, selon `common.settings.DEFAULT_MODEL`). Les doublons `(zone_id, valid_time_utc)` pour ce modèle, dates incohérentes et références absentes bloquent la publication. Les Forecast, leurs révisions et les autres modèles sont exclus. L'utilitaire séparé `select_forecast_as_of` sélectionne, pour chaque zone/heure future/modèle/type horaire, la dernière collecte au plus tard à une date de décision munie d'un fuseau ; il rejette les clés de révision dupliquées. Il n'alimente aucun KPI ici. La collecte est un proxy de disponibilité.

Le seuil d'étude par défaut `--threshold-mm 10.0` signifie `precipitation_mm >= 10` pour une heure. Il est configurable, doit être fini et positif, et **n'est pas un seuil officiel**. La classe observée `intense`, `below_threshold` ou `unknown` décrit la précipitation, pas une prédiction ML. Une valeur météo n'est exploitable que si `quality_status=valid` et si la valeur est finie, non nulle et non négative. Les valeurs nulles ne deviennent jamais zéro.

### Sorties et grains

Les chemins suivants sont les nouvelles sorties R3.2 proposées ; ils ne supposent pas que les tables sont déjà présentes. Chaque exécution ajoute un instantané Delta identifié par un `run_id` unique, affiché avant écriture. **Ne jamais sommer plusieurs `run_id`** : sélectionner un seul run complet par job, modèle et seuil. Les écritures des tables d'un job ne sont pas atomiques entre elles ; vérifier la fin de chaque publication. Un nouvel essai crée un nouveau run et conserve les précédents ; aucune suppression n'est effectuée.

- `s3a://gold/kpi_meteo_period` : une ligne par `(run_id, period_type, period_start, zone_id, source_model)` avec `period_type` (`day` ou `month`, string), `period_start` (date UTC), `zone_id` et `source_model` (string). Colonnes `observed_hours`, `quality_valid_hours`, `valid_precip_hours`, `valid_gust_hours`, `intense_hours`, `intense_episodes_started`, `concerned_zones`, `expected_hours` (long), `max_gust_kmh`, `precip_sum_mm`, `observation_coverage`, `precip_coverage`, `intense_frequency`, `episodes_per_24_valid_hours`, `threshold_mm_per_hour` (double), puis `run_id`/`gold_job` (string) et `gold_ingested_at_utc` (timestamp). `concerned_zones` vaut ici 0 ou 1 ; le nombre distinct multi-zones est fourni par le cube. Pas de ligne pour une zone/période entièrement absente.
- `s3a://gold/cube_meteo_monthly` : une ligne par `(run_id, grouping_id, period_start, zone_id, intensity_class, source_model)`, avec dimensions omises à NULL selon `grouping_id` (long). `period_start` est le premier jour UTC du mois ; `zone_id`, `intensity_class`, `source_model` sont des chaînes. Mesures : `observed_hours`, `valid_precip_hours`, `intense_hours`, `concerned_zones` (long), `precip_sum_mm`, `threshold_mm_per_hour` (double), `run_id` et `gold_job` (string), `gold_ingested_at_utc` (timestamp). Un NULL de dimension indique un sous-total ; `unknown` est une classe réelle. Les cumuls multi-zones représentent une somme de mesures zone-heures, pas une hauteur de pluie régionale.
- `s3a://gold/kpi_road_exposure` : optionnel, une ligne par `(run_id, period_type, period_start, source_model, snapshot_sha256, buffer_radius_km)`. Les chaînes identifient période, modèle et snapshot ; `period_start` est une date UTC, `buffer_radius_km` et `threshold_mm_per_hour` sont des doubles. `exposed_segment_count` et `linked_concerned_zones` sont des longs, suivis de `run_id`/`gold_job` (string), `gold_ingested_at_utc` (timestamp). Une période sans association intense ne produit pas de ligne ; l'absence de ligne n'est pas à interpréter sans connaître la couverture des sources.

### Formules et limites

- `observed_hours` compte les heures disponibles ; `expected_hours` vaut 24 pour un jour ou 24 × nombre de jours du mois complet. Les couvertures sont respectivement `observed_hours / expected_hours` et `valid_precip_hours / expected_hours`. Un mois partiellement chargé aura donc une couverture inférieure à 1.
- `intense_hours` compte les heures de précipitation valide au-dessus ou égales au seuil ; `intense_frequency = intense_hours / valid_precip_hours`, NULL si le dénominateur est nul. C'est une proportion d'heures, pas une fréquence d'événements par unité de temps.
- Un épisode est une suite d'heures intenses consécutives par zone : `intense_episodes_started` compte son début dans la période. Une heure manquante ou inconnue interrompt la suite ; au début de la source, un épisode peut être tronqué. Un épisode à cheval sur deux périodes est compté uniquement dans celle de son début.
- `episodes_per_24_valid_hours = 24 × intense_episodes_started / valid_precip_hours`, NULL sans heure de précipitation valide : c'est un taux de débuts par 24 heures valides, sensible aux interruptions et aux épisodes tronqués, et non un nombre de jours affectés.
- `precip_sum_mm` additionne les précipitations valides disponibles et `max_gust_kmh` prend le maximum des rafales valides ; ces valeurs sont NULL en l'absence de mesure valide. `quality_valid_hours` est le nombre d'heures portant `quality_status=valid`.
- L'exposition routière nécessite explicitement un snapshot OSM et un rayon. Le pont R2 a pour clé `(zone_id, road_segment_id, snapshot_sha256, buffer_radius_km)` ; les clés dupliquées ou la qualité invalide bloquent la publication. Après sélection des zones ayant au moins une heure intense dans la période, `exposed_segment_count` compte les `road_segment_id` distincts : un segment associé à plusieurs zones ne compte qu'une fois au total. Ce sont des associations spatiales et une exposition météorologique potentielle, pas des fermetures ni un danger réel. Les longueurs ne sont pas sommées : les intersections de buffers peuvent se recouvrir et leur union géométrique n'est pas calculée.

Le cube exécute réellement, sur les heures historiques préparées :

```sql
SELECT period_start, zone_id, intensity_class,
       grouping_id(period_start, zone_id, intensity_class) AS grouping_id,
       count(*) AS observed_hours,
       sum(CASE WHEN precip_valid THEN 1 ELSE 0 END) AS valid_precip_hours,
       sum(CASE WHEN intense THEN 1 ELSE 0 END) AS intense_hours,
       sum(CASE WHEN precip_valid THEN precipitation_mm END) AS precip_sum_mm,
       count(DISTINCT CASE WHEN intense THEN zone_id END) AS concerned_zones,
       max(source_model) AS source_model,
       max(threshold_mm_per_hour) AS threshold_mm_per_hour
FROM prepared_monthly
GROUP BY CUBE (period_start, zone_id, intensity_class)
HAVING count(*) > 0
```

Exemples d'exécution ultérieure, avec les dimensions et faits R3.1 déjà alimentés :

```powershell
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" analytics/build_kpis.py --model best_match --threshold-mm 10
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" analytics/cube_spark_sql.py --model best_match --threshold-mm 10
```

Pour ajouter l'exposition, ajouter au premier job `--bridge-table s3a://gold/bridge_zone_road --snapshot-sha256 <sha256-existant> --radius-km <rayon-existant>`. La table du pont est lue sans modification. R3.1 et R3.2 n'ont pas encore été validés sur MinIO réel. R3.3 traitera la préparation et l'évaluation des modèles MLlib, en respectant les coupures temporelles et la disponibilité des données.
