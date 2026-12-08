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

### Exposition routière historique validée

- Pont : `s3a://gold/bridge_zone_road`, version Delta 0 ; 139 230 associations
  pour 15 zones. Routes : `s3a://silver/osm_roads`, version 0, 428 580 segments.
  Buffers : `s3a://silver/zone_buffers`, version 0, rayon 10 km, EPSG:4326.
- Snapshot Geofabrik du 30 novembre 2026 : SHA-256
  `777722012b9abff644530ad94ed1c8235153785a6e4804b2ffc0757dfe601518`.
- Run d'exposition : `r3road_20261207_01`, sous
  `s3a://gold/kpi_vigilance_road/r3road_20261207_01/` : tables Delta `zone`
  (5 655 lignes), `period` (377 lignes) et `manifest` (`status = complete`).
  Les trois sont à la version Delta 0. Le manifeste indique les versions et
  runs de vigilance `r37d7_20261207_full_01` et KPI météo
  `f1d652375c584ee7ad2d0c4c1037cae9`.
- Clés : `(run_id, period_type, period_start, zone_id)` pour `zone` et
  `(run_id, period_type, period_start)` pour `period`. Filtrer un seul run,
  `period_type = 'day'` ou `'month'`, un snapshot et un rayon ; les dates sont UTC.
- `zone` contient `decision_hours`, `vigilance_hours`, les mesures valides et
  le cumul pluie / maximum rafales aux heures signalées, `road_segments_in_buffer`,
  `exposed_segments`, et les KPI météo de la période préfixés `weather_`.
  `period` contient `zones_in_vigilance`, `zone_vigilance_hours`, les mesures
  météo des heures signalées, `road_segments_distinct` et
  `exposed_segments_distinct`. Les noms, types et définitions complets figurent
  dans `analytics/ROAD_VIGILANCE_SPEC.md`.

Exemple Spark SQL après lecture des tables Delta en vues `road_period` et `road_manifest` :

```sql
SELECT p.period_start, p.zones_in_vigilance, p.exposed_segments_distinct
FROM road_period p JOIN road_manifest m ON p.run_id = m.run_id
WHERE m.status = 'complete' AND p.run_id = 'r3road_20261207_01'
  AND p.period_type = 'month'
  AND p.snapshot_sha256 = '777722012b9abff644530ad94ed1c8235153785a6e4804b2ffc0757dfe601518'
  AND p.buffer_radius_km = 10.0;
```

Un segment est dit potentiellement exposé si au moins une zone contenant ce
segment a au moins une décision positive durant la période ; il est compté une
fois dans le total distinct. Cela ne prouve pas une exposition simultanée à un
phénomène, un accident, un danger réel ou une route fermée. Le réseau OSM de
novembre 2026 est projeté rétrospectivement sur la météo 2025 ; il n'est pas un
historique vérifié du réseau. Afficher les mentions © OpenStreetMap contributors
et ODbL et conserver la provenance Geofabrik.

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
