# Transfert R3 vers R4 : tables Delta historiques

Cet export comprend uniquement quatre tables Gold et leurs journaux Delta : KPI,
cube, fait vigilance et manifeste de complétude. Il ne comprend ni modèle ML,
ni base MLflow, ni identifiants MinIO. Source : branche
`feature/r3-analytics-ml`, commit `bf8449f`. Les effectifs et les versions Delta
sont conservés dans `export_inventory.json` ; `SHA256SUMS` contient les
empreintes de tous les fichiers de table exportés.

## Restaurer dans un environnement MeteoRoute Docker

1. Décompresser l'archive dans le dossier du dépôt R4, par exemple sous
   `artifacts/r4_handoff_bf8449f_20261207/`. Le dossier `gold/` et `restore.py`
   doivent se trouver au même niveau que ce README.
2. Utiliser un MinIO déjà configuré pour R4, un bucket existant et les
   identifiants fournis localement au conteneur ingestion par la configuration
   Docker de R4. Ne pas envoyer de fichier `.env` avec l'export.
3. Avec l'image ingestion MeteoRoute disposant de boto3, lancer depuis la racine
   du dépôt (adapter le bucket et choisir un préfixe neuf) :

```powershell
docker compose --profile tools run --rm --no-deps -T ingestion python3 /opt/meteoroute/artifacts/r4_handoff_bf8449f_20261207/restore.py --endpoint http://minio:9000 --bucket gold --prefix r4-handoff-bf8449f-20261207
```

Le script vérifie d'abord les SHA-256 locaux et refuse un préfixe déjà occupé.
Chaque objet est créé avec une condition d'absence puis relu et comparé par
SHA-256. En cas d'interruption, conserver les objets partiels et choisir un
autre préfixe pour une nouvelle tentative. Ne pas restaurer directement sur
les tables `gold/` existantes. Adapter l'endpoint si MinIO porte un autre nom
sur le réseau Docker. Les credentials restent dans l'environnement du conteneur.

## Lire dans Spark

Configurer la session Spark avec Delta Lake et S3A, puis UTC :

```python
spark.conf.set('spark.sql.session.timeZone', 'UTC')
base = 's3a://gold/r4-handoff-bf8449f-20261207/gold/'
for name in ('kpi_meteo_period', 'cube_meteo_monthly', 'fact_vigilance', 'fact_vigilance_manifest'):
    spark.read.format('delta').load(base + name).createOrReplaceTempView(name)
```

Sélectionner un seul run, et une seule granularité KPI ou un seul niveau cube :

```sql
SELECT zone_id, period_start, intense_hours, precip_sum_mm, max_gust_kmh
FROM kpi_meteo_period
WHERE run_id = 'f1d652375c584ee7ad2d0c4c1037cae9'
  AND source_model = 'best_match' AND threshold_mm_per_hour = 10.0
  AND period_type = 'month'
ORDER BY period_start, zone_id;

SELECT period_start, zone_id, intensity_class, observed_hours, intense_hours
FROM cube_meteo_monthly
WHERE run_id = '9f45f4341e7a41ff922299efcee8c8ac'
  AND source_model = 'best_match' AND threshold_mm_per_hour = 10.0
  AND grouping_id = 0
ORDER BY period_start, zone_id, intensity_class;

SELECT f.zone_id, f.decision_time_utc, f.horizon_start_utc, f.horizon_end_utc,
       f.positive_probability, f.predicted_class
FROM fact_vigilance f JOIN fact_vigilance_manifest m ON f.run_id = m.run_id
WHERE m.run_id = 'r37d7_20261207_full_01' AND m.status = 'complete'
ORDER BY f.decision_time_utc, f.zone_id;
```

Pour vérifier aussi l'unicité des clés et l'effectif du manifeste :

```python
from machine_learning.inference.build_fact_vigilance import read_complete_run
facts = read_complete_run(spark, base + 'fact_vigilance', base + 'fact_vigilance_manifest',
                          'r37d7_20261207_full_01')
print(facts.count())  # 131400
```

Le fait est au grain `(run_id, zone_id, decision_time_utc)` ; la classe publiée
utilise la probabilité brute non calibrée et le seuil 0,3. Les 131 400
prédictions couvrent toutes les heures 2025. Le test ML n'a évalué que 131 355
exemples : les trois dernières décisions de l'année dans chacune des 15 zones
ont été exclues de l'évaluation parce que leur horizon de label déborde sur
2026. L'inférence, elle, ne nécessite aucun label futur.

Ce sont des simulations historiques, sans garantie de disponibilité des
réanalyses au moment de la décision. Une vigilance ne prédit pas une fermeture
de route ni un danger routier avéré. Ne pas sommer les sous-totaux du cube avec
les lignes détaillées, ni les KPI quotidiens avec les KPI mensuels.
