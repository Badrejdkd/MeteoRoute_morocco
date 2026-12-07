# Contrat R4 — données historiques R3

## KPI et cube météo

Les deux publications réelles vérifiées portent sur les observations historiques
2021–2025, `source_model = 'best_match'`, avec un seuil expérimental de pluie
intense de 10 mm/h. Elles utilisent deux `run_id` distincts :

| Table Delta | Run vérifié | Lignes | Grain et sélection |
| --- | --- | ---: | --- |
| `s3a://gold/kpi_meteo_period` | `f1d652375c584ee7ad2d0c4c1037cae9` | 28 290 | `(run_id, period_type, period_start, zone_id, source_model)` ; filtrer `period_type = 'day'` ou `'month'` |
| `s3a://gold/cube_meteo_monthly` | `9f45f4341e7a41ff922299efcee8c8ac` | 2 018 | `(run_id, grouping_id, period_start, zone_id, intensity_class, source_model)` ; choisir le niveau `grouping_id` |

Le KPI comporte notamment les heures observées et intenses, le cumul de pluie,
les rafales maximales et la couverture. Le cube contient des lignes détaillées
et des sous-totaux : `grouping_id = 0` désigne le niveau détaillé et `7` le
total général. Ne pas additionner des niveaux de regroupement, ni les lignes
quotidiennes et mensuelles. Sélectionner explicitement un seul `run_id` pour
chaque table, ainsi que le modèle et le seuil concernés. Les classes d'intensité
météorologique du cube ne sont pas des prédictions ML. Les schémas complets
et la signification des mesures figurent dans `analytics/README.md`.

## Vigilance historique 2025

Le run vérifié `r37d7_20261207_full_01` contient 131 400 lignes pour 15 zones,
du 1er janvier au 31 décembre 2025 inclus, horaires UTC. Le pilote est isolé
sous `gold/r37d7/pilot` et ne doit pas être combiné au run complet.

- Faits Delta : `s3a://gold/fact_vigilance`.
- Manifeste Delta : `s3a://gold/fact_vigilance_manifest` ; statut `complete`.
- Clé : `(run_id, zone_id, decision_time_utc)` ; grain : une heure de décision par zone et par run.
- Modèle : GBT quick `r37d6_20261207_01`, run MLflow
  `9793d15c59a54a299b98cba7e920c8a1`, seuil de décision 0,3 ; seuils
  expérimentaux du label : pluie 10 mm/h et rafales 50 km/h.
- Source météo : `s3a://gold/fact_meteo_hourly@delta-version=1`, modèle source
  `best_match`, observations historiques uniquement.

## Schéma des faits

Les colonnes `zone_id`, `algorithm`, `model_id`, `model_version`, `dataset_version`,
`training_dataset_provenance`, `weather_source_model`, `data_type`, `run_id` sont de type
`string`. `decision_time_utc`, `horizon_start_utc`, `horizon_end_utc`, `fetched_at_utc`,
`weather_issued_at_utc`, `published_at_utc` sont de type `timestamp` UTC.
`model_prediction` et `predicted_class` sont de type `integer` ;
`positive_probability`, `decision_threshold`, `precip_threshold_mm` et
`gust_threshold_kmh` sont de type `double`. Les champs Delta sont déclarés
nullable à la relecture ; les contrôles de publication imposent les clés et
valeurs critiques. `weather_issued_at_utc` est NULL pour ce replay.

`positive_probability` est la sortie brute non calibrée du modèle.
`predicted_class` est calculée avec `positive_probability >= 0.3` ;
`model_prediction` est la prédiction native du modèle à son propre seuil et
peut différer. Les horizons sont respectivement décision + 1 h et décision + 3 h.

## Lecture d'un seul run

Utiliser de préférence `read_complete_run`, qui vérifie l'unicité du manifeste,
les clés et le nombre de lignes :

```python
from machine_learning.inference.build_fact_vigilance import read_complete_run

facts = read_complete_run(
    spark, 's3a://gold/fact_vigilance', 's3a://gold/fact_vigilance_manifest',
    'r37d7_20261207_full_01',
)
```

Requête Spark SQL équivalente pour sélectionner le run et son statut ; à elle
seule, elle ne réalise pas les contrôles d'intégrité de `read_complete_run` :

```sql
SELECT f.*
FROM delta.`s3a://gold/fact_vigilance` f
JOIN delta.`s3a://gold/fact_vigilance_manifest` m ON f.run_id = m.run_id
WHERE m.run_id = 'r37d7_20261207_full_01' AND m.status = 'complete'
```

Il s'agit d'une **simulation rétrospective**, non d'une prévision opérationnelle :
la disponibilité des réanalyses à l'heure de décision n'est pas démontrée.
Une prédiction de vigilance ne signifie ni route dangereuse ni route fermée.
Les décisions des trois dernières heures ont un horizon qui déborde sur 2026 ;
aucun label futur n'a été utilisé pour les produire. Les écritures des deux
tables ne sont pas transactionnelles entre elles : ne consommer que les runs
avec manifeste complet et ne pas modifier un run publié.
