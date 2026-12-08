# MeteoRoute Morocco
## Contribution individuelle — Yasser Hadli
### R3 — Analytics & Machine Learning

Projet du module **Processus Décisionnel Big Data**, EMSI, encadré par Mme F. Mdarbi.
Ce dossier décrit ma contribution R3 et son intégration avec les travaux du groupe.
Les résultats chiffrés correspondent à l'environnement local documenté le 7 décembre
2026, et non à une plateforme de vigilance opérationnelle.

## Sommaire

1. [Présentation générale](#1-présentation-générale-du-projet)
2. [Mon rôle R3](#2-présentation-de-mon-rôle-r3)
3. [Architecture de mon travail](#3-architecture-de-mon-travail)
4. [R3.1 — Modélisation Gold](#4-r31--modélisation-gold)
5. [R3.2 — Analytics et Spark SQL](#5-r32--analytics-et-spark-sql)
6. [R3.3 — Feature engineering](#6-r33--feature-engineering)
7. [R3.4 — Machine learning](#7-r34--machine-learning)
8. [R3.5 — Évaluation et MLflow](#8-r35--évaluation-et-mlflow)
9. [R3.6 — Inférence historique](#9-r36--inférence-historique)
10. [Intégration OpenStreetMap](#10-intégration-openstreetmap)
11. [KPI d'exposition routière](#11-kpi-dexposition-routière)
12. [Qualité, tests et reproductibilité](#12-qualité-tests-et-reproductibilité)
13. [Difficultés techniques](#13-difficultés-techniques-rencontrées)
14. [Résultats finaux](#14-résultats-finaux-de-r3)
15. [Transmission à R4](#15-transmission-de-r3-vers-r4)
16. [Technologies et compétences](#16-technologies-et-compétences-mobilisées)
17. [Limites et perspectives](#17-limites-et-perspectives)
18. [Conclusion personnelle](#18-conclusion-personnelle)

## 1. Présentation générale du projet

MeteoRoute Morocco est un projet collectif de plateforme Big Data consacré à
l'analyse des conditions météo et de leur relation spatiale potentielle avec
le réseau routier marocain. La problématique est de transformer des données
météorologiques horaires et des données géographiques hétérogènes en indicateurs
traçables, puis en un support de visualisation. Il ne délivre pas d'avis officiel
de circulation.

Le projet suit une architecture **Lambda** : une voie batch traite les archives
et les snapshots, tandis qu'une voie streaming est prévue pour les flux météo.
Le stockage suit une organisation médaillon : **Bronze** pour les données brutes,
**Silver** pour leur nettoyage et leur contrôle, **Gold** pour les données
analytiques. Le socle comprend notamment Open-Meteo, OpenStreetMap, NiFi, Kafka,
Spark, Delta Lake, MinIO, Airflow, MLflow et Docker. La validation présentée ici
concerne le scénario historique batch ; elle ne valide pas une chaîne de prévision
en temps réel. Voir le [README du projet](README.md).

## 2. Présentation de mon rôle R3

Ma responsabilité porte sur les dimensions et faits Gold, les KPI et le cube,
la préparation des données ML, la comparaison et l'évaluation des modèles, le
suivi MLflow, l'inférence historique et les contrats de transmission à R4. J'ai
également réalisé l'intégration locale des données routières et des indicateurs
d'exposition, en réutilisant les traitements existants.

| Pôle | Travail et dépendance |
| --- | --- |
| R1 — Badre El Mouden | Ingestion Open-Meteo et OSM, Bronze et flux ; R3 consomme les données mises à disposition. |
| R2 — Douae Kouchih | Silver, qualité, buffers et pont spatial ; R3 réutilise les contrats et scripts R2. |
| R3 — Yasser Hadli | Modélisation Gold, analyse, ML, validation historique et interface de consommation. |
| R4 | Dashboard, orchestration et supervision de son périmètre ; l'intégration et la restitution côté R4 restent à réaliser. |

Je distingue donc le **développement R3**, l'exécution locale de composants R1/R2
préexistants et les tâches qui appartiennent à R4. Les pipelines d'ingestion,
de nettoyage et de géotraitement R1/R2 ne me sont pas attribués ici.

## 3. Architecture de mon travail

```mermaid
flowchart LR
    A[Open-Meteo et OSM] --> B[Bronze - R1]
    B --> C[Silver et qualité - R2]
    C --> D[Dimensions et faits Gold - R3.1]
    C --> E[Pont zone-route - R2]
    D --> F[KPI et cube - R3.2]
    D --> G[Features et labels - R3.3]
    G --> H[MLlib et évaluation - R3.4 / R3.5]
    H --> I[Modèle gelé et MLflow]
    I --> J[Vigilance historique - R3.6]
    D --> J
    E --> K[Exposition routière R3]
    F --> K
    J --> K
    F --> L[Contrats et archives pour R4]
    J --> L
    K --> L
```

Le chemin historique principal part de `silver/meteo_hourly` et du référentiel
de zones. Les prévisions et leurs révisions possèdent d'autres clés et ne sont
pas mélangées aux agrégations ou à l'apprentissage historiques. Le fait Gold
alimente le dataset ML ; le modèle gelé et son seuil produisent ensuite des
faits de vigilance. MLflow conserve la traçabilité de l'expérience, tandis que
les tables Delta et leurs manifestes fournissent l'interface R4.

## 4. R3.1 — Modélisation Gold

Les scripts [build_dimensions.py](analytics/build_dimensions.py),
[build_facts.py](analytics/build_facts.py) et [gold_utils.py](analytics/gold_utils.py)
construisent les tables à partir des contrats R2. Fuseau UTC, clés, valeurs
critiques et références aux dimensions sont contrôlés.

| Table | Grain et données principales |
| --- | --- |
| `s3a://gold/dim_zone` | Une ligne par `zone_id` ; nom, région, coordonnées et attributs stables du référentiel courant. Dimension non historisée. |
| `s3a://gold/dim_date` | Une ligne par `date_key` UTC ; année, trimestre, mois, jour et jour de semaine. |
| `s3a://gold/fact_meteo_hourly` | Une observation historique par `(zone_id, valid_time_utc, data_type, source_model)` ; température, humidité, pluie, code météo, vent, rafales et provenance. Les révisions forecast ont des clés supplémentaires. |

Les mesures météo sont des `double`, sauf `weather_code` entier ; les heures sont
des timestamps et `date_key` une date. Le contrat et les colonnes détaillés sont
dans le [README Analytics](analytics/README.md). Les MERGE ajoutent ou mettent à
jour sans suppression et évitent les doublons lors d'un rejeu identique. Les
écritures des différentes tables ne forment pas une transaction commune : un
seul écrivain et une reprise contrôlée sont nécessaires.

Dans l'environnement validé, le fait historique `best_match`, version Delta 1,
contient **657 360 observations pour 15 zones**, de 2021 à 2025. Source :
[rapport R3 réel](machine_learning/inference/RAPPORT_R37_REEL.md).

## 5. R3.2 — Analytics et Spark SQL

[build_kpis.py](analytics/build_kpis.py) calcule des indicateurs historiques par
zone et période UTC, jour ou mois : heures observées, précipitations intenses,
épisodes, cumul de pluie, rafale maximale, fréquence, couverture et qualité.
Le seuil de pluie de **10 mm/h** est une valeur expérimentale configurable,
non un seuil officiel. La fréquence utilise les heures de précipitation valides ;
les données manquantes ne sont pas interprétées comme des zéros.

[cube_spark_sql.py](analytics/cube_spark_sql.py) calcule réellement un cube par
mois, zone et classe d'intensité météo, avec `GROUP BY CUBE` et `grouping_id`.
Le niveau détaillé et les sous-totaux ne doivent pas être additionnés ensemble.
La classe météo observée ne correspond pas à la prédiction ML. Le code sélectionne
une source historique et contrôle les clés et dimensions avant agrégation.

Les publications réelles comprennent **28 290 lignes KPI** et **2 018 lignes
de cube**. Le contrôle indépendant des totaux est décrit dans
[check_r32_real.py](tests/integration/check_r32_real.py) et les formules dans
le [README Analytics](analytics/README.md).

## 6. R3.3 — Feature engineering

Le [module de labels](machine_learning/features/build_labels.py), le
[module de features](machine_learning/features/build_features.py) et le
[découpage temporel](machine_learning/training/split_temporal.py) sélectionnent
les réanalyses `historical` et le modèle source `best_match`.

Pour une zone à l'heure t, le label vaut **1** si une pluie valide d'au moins
10 mm/h ou une rafale valide d'au moins 50 km/h est confirmée à t+1, t+2 ou
t+3. Il vaut **0** si les deux mesures sont valides aux trois heures et qu'aucune
ne dépasse les seuils ; sinon il est inconnu et exclu de l'apprentissage.
Ces seuils sont expérimentaux, pas des valeurs officielles.

Les **29 variables numériques** sont les cinq mesures à t, leurs quinze lags
exacts à t−1, t−3 et t−6, six agrégats sur t−6 à t−1, puis heure, jour de
semaine et mois UTC. Les deux variables catégorielles sont `zone_id` et la
saison. Les agrégats comprennent somme et moyenne de pluie, moyennes de
température, humidité et vent et maximum de rafales. Les fenêtres utilisent le
temps réel et exigent six mesures valides : une heure absente ne devient pas
un simple décalage de ligne. Les valeurs manquantes restent explicites ; les
lignes non admissibles sont exclues du dataset d'entraînement.

Le train couvre 2021–2023, la validation 2024 et le test 2025. Les trois
dernières heures de chaque période sont en embargo pour éviter qu'un label
franchisse une frontière. Les features sont calculées avant le découpage pour
conserver le contexte passé, sans injecter de valeur future dans le vecteur.
Voir le [contrat ML](machine_learning/README.md).

## 7. R3.4 — Machine learning

Les pipelines [build_pipeline.py](machine_learning/training/build_pipeline.py)
et [train_models.py](machine_learning/training/train_models.py) comparent
LogisticRegression, RandomForestClassifier et GBTClassifier. Les transformations
sont ajustées sur train : imputation numérique, indexation et encodage
catégoriels, assemblage des variables ; la régression logistique ajoute une
standardisation. Les seuils, labels futurs et colonnes d'audit ne sont pas des
features.

Le mode `quick` utilise la seed 42, trois itérations pour la régression et le
GBT, trois arbres pour la forêt et une profondeur de 2 pour les arbres. Ce
protocole limité n'est pas une optimisation exhaustive. Le dataset réel
`s3a://gold/ml_r37d3_train_validation_20261207`, version Delta 0, contient
**394 065 lignes train** et **131 715 validation**.

| Modèle quick | PR-AUC sur validation 2024 |
| --- | ---: |
| LogisticRegression | 0,7549 |
| RandomForestClassifier | 0,6685 |
| GBTClassifier | **0,7777** |

La sélection utilise la PR-AUC de validation, sans consulter le test 2025.
Sources : [rapport final R3](analytics/RAPPORT_R3_FINAL.md) et
[rapport de validation réelle](machine_learning/inference/RAPPORT_R37_REEL.md).

## 8. R3.5 — Évaluation et MLflow

[evaluate.py](machine_learning/evaluation/evaluate.py) mesure l'aire sous la
courbe précision-rappel (PR-AUC), la précision `TP/(TP+FP)`, le rappel
`TP/(TP+FN)` et le F1. Sur validation, les seuils 0,3 à 0,7 par pas de 0,1 ont
été comparés ; le choix maximise F1. En cas d'égalité, la règle privilégie le
seuil le plus proche de 0,5 puis le plus petit. Le GBT quick a été gelé à
**0,3** avant le test, avec ses paramètres et la provenance des données.

| Ensemble | Lignes | PR-AUC | Précision | Rappel | F1 | TP | FP | TN | FN |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Validation 2024 | 131 715 | 0,7777 | 0,7224 | 0,7362 | 0,7292 | 5 525 | 2 123 | 122 087 | 1 980 |
| Test 2025, après gel | 131 355 | 0,7527 | 0,6965 | 0,7083 | 0,7023 | 5 052 | 2 201 | 122 021 | 2 081 |

Le modèle a été sauvegardé puis relu à
`s3a://gold/r37d6/staging/r37d6_20261207_01/model`. Son manifeste et les
empreintes ont été vérifiés dans un autre conteneur. Le run MLflow est
`9793d15c59a54a299b98cba7e920c8a1`. [tracking.py](machine_learning/evaluation/tracking.py)
et [r37d6_finalize.py](machine_learning/evaluation/r37d6_finalize.py) décrivent
la journalisation et le gel. Le stockage MLflow et le modèle ne sont pas dans
Git ; la probabilité n'est pas calibrée. Les faux négatifs restent une limite
importante : ces métriques ne permettent pas de garantir la sécurité routière.

## 9. R3.6 — Inférence historique

[build_fact_vigilance.py](machine_learning/inference/build_fact_vigilance.py)
recharge la sélection gelée, reconstruit les features causales et applique le
mode `historical_replay`, sans entraînement. La classe publiée utilise
`positive_probability >= 0.3`. Les horizons couvrent t+1 à t+3 et la
provenance inclut modèle, seuil, source météo et run.

La table `s3a://gold/fact_vigilance` a pour clé
`(run_id, zone_id, decision_time_utc)` et contient **131 400 prédictions** en
2025 pour 15 zones sous le run `r37d7_20261207_full_01`. Le manifeste
`s3a://gold/fact_vigilance_manifest` porte le statut `complete`. Les probabilités,
clés, heures et provenance ont été contrôlées en relecture indépendante. Le
pilote et le lot complet ont été rejoués sans doublon, selon le
[rapport réel](machine_learning/inference/RAPPORT_R37_REEL.md).

Les **45 lignes de plus** que les 131 355 lignes évaluées correspondent aux
trois dernières heures par zone : une prédiction ne nécessite pas de label futur,
contrairement à l'évaluation. Les écritures du fait et du manifeste ne sont pas
atomiques entre elles ; R4 doit sélectionner un run complet et appliquer les
contrôles de `read_complete_run`.

## 10. Intégration OpenStreetMap

L'intégration locale a utilisé les composants R1/R2 existants, sans leur
attribuer un nouveau développement R3. La source est le snapshot Geofabrik
OSM du **30 novembre 2026**, SHA-256
`777722012b9abff644530ad94ed1c8235153785a6e4804b2ffc0757dfe601518`.
Une lecture HTTPS indépendante a confirmé la taille et l'empreinte ; aucun hash
officiel signé indépendant n'a été obtenu.

| Étape locale | Table Delta | Résultat vérifié |
| --- | --- | --- |
| Bronze R1 | `s3a://bronze/osm_roads_raw` v0 | 879 719 tronçons bruts |
| Nettoyage R2 | `s3a://silver/osm_roads` v0 | 428 580 segments valides distincts ; 50 attentes Great Expectations réussies |
| Buffers R2 | `s3a://silver/zone_buffers` v0 | 15 zones, rayon 10 km ; construction en projection AEQD locale puis stockage EPSG:4326 |
| Pont spatial R2 | `s3a://gold/bridge_zone_road` v0 | 139 230 associations et 15 zones |

Les contrôles incluent unicité, géométries, cohérence du snapshot, rayon et
références. GeoPandas et Shapely sont utilisés dans les scripts spatiaux R2.
Les 10 km sont une hypothèse configurable. Le détail des étapes et limites est
dans le [rapport d'intégration OSM](analytics/RAPPORT_OSM_R3_EN_COURS.md).

## 11. KPI d'exposition routière

Les scripts [road_vigilance_kpis.py](analytics/road_vigilance_kpis.py) et
[publish_road_vigilance.py](analytics/publish_road_vigilance.py) associent
vigilance, météo et pont zone-route. Une zone est signalée pour une période si
au moins une décision de cette période est positive. Un segment est alors dit
**potentiellement exposé** s'il est présent dans au moins une zone signalée.
La jointure routière suit l'agrégation par zone et période ; au total global,
un même identifiant de segment n'est compté qu'une fois, même s'il appartient
à plusieurs zones. Les niveaux jour et mois ne sont pas à sommer entre eux.

Le run `r3road_20261207_01` est publié sous
`s3a://gold/kpi_vigilance_road/r3road_20261207_01/` :

| Table Delta v0 | Grain | Lignes |
| --- | --- | ---: |
| `zone` | `(run_id, period_type, period_start, zone_id)` | 5 655 |
| `period` | `(run_id, period_type, period_start)` | 377 |
| `manifest` | Run, statut et provenance | 1, statut `complete` |

En janvier 2025, les contrôles ont relevé **14 zones signalées**, 486
zone-heures de vigilance et **122 719 segments distincts potentiellement
exposés**. Le cumul aux heures signalées est une somme de zone-mm, non une
hauteur régionale. Voir les formules et schémas dans la
[spécification routière](analytics/ROAD_VIGILANCE_SPEC.md).

## 12. Qualité, tests et reproductibilité

Les tests unitaires R3 utilisent des données synthétiques pour vérifier clés,
UTC, doublons, valeurs absentes, séparation historique/forecast, fenêtres,
labels, séparation temporelle, modèles et publication. Les tests d'exposition
examinent aussi les segments partagés et les niveaux d'agrégation. Lors de
l'audit Git final, `test_gold_utils_unit.py` et `test_road_vigilance_kpis.py`
ont donné **7 tests réussis en 56,96 s** dans l'environnement Spark isolé.
Cela ne représente pas une nouvelle exécution de toute la suite.

Les scripts d'intégration incluent :

- [smoke Delta et MLlib](tests/integration/smoke_r37_delta_mllib.py) : création,
  lecture, MERGE, rejeu, mise à jour et sauvegarde/relecture d'un petit modèle synthétique ;
- [smoke S3A/MinIO](tests/integration/smoke_r37b_s3a_delta.py) : mêmes principes
  sur un emplacement de test isolé ;
- [contrôle R2 en lecture seule](tests/integration/check_r37c_r2_readonly.py) :
  schémas, zones, clés, provenance et cohérence du pont ;
- [contrôle du dataset ML](tests/integration/check_r37d4_dataset.py) et
  [validation vigilance](tests/integration/r37d7_vigilance_real.py).

Les rapports documentent des relectures dans un autre conteneur, un rejeu Delta
identique, les 50 attentes Great Expectations R2 sur les routes et des empreintes
SHA-256. Les vérifications d'intégrité facilitent le transfert mais ne prouvent
pas à elles seules l'authenticité d'une source ou la disponibilité future des
tables. Les tests synthétiques et les résultats réels sont distincts.

## 13. Difficultés techniques rencontrées

- **Ressources** : sur un poste d'environ 16 Go, les jobs ont été exécutés de
  façon séquentielle, avec des ressources Spark bornées ; les traitements SIG
  nécessitent une marge de mémoire et de disque adaptée.
- **Spark sous Windows** : des versions locales divergentes de Spark et PySpark
  ont compliqué les tests ; un environnement Python 3.11 dédié avec PySpark
  3.5.5 a servi aux tests de transformation, sans modification globale.
- **Hadoop NativeIO** : les écritures et relectures Delta locales ont échoué sous
  Windows ; le smoke test Linux dans Docker avec Spark 3.5.5, Hadoop 3.3.4 et
  Delta 3.3.2 a ensuite validé Delta et la sauvegarde/relecture MLlib.
- **MLflow** : le file store initial a échoué avec `Run not found`. Un backend
  SQLite local persistant a été utilisé et relu dans un autre conteneur. Les
  sources disponibles ne démontrent pas à elles seules la cause racine exacte
  de l'erreur initiale.
- **Snapshots OSM** : les effectifs diffèrent du rapport R2 car le snapshot
  utilisé ici est différent. Les comparaisons exigent date et empreinte explicites.
- **Export sous Windows** : une première archive OSM était incomplète à cause de
  chemins longs ; une seconde archive `v2` a été préparée et contrôlée. La
  restauration dans l'environnement propre de R4 reste à vérifier.

## 14. Résultats finaux de R3

| Livrable | Chemin ou identifiant | Objectif | Validation documentée |
| --- | --- | --- | --- |
| Dimensions et fait | [build_dimensions.py](analytics/build_dimensions.py), [build_facts.py](analytics/build_facts.py) | Modèle Gold horaire | 657 360 faits historiques, 15 zones |
| KPI météo | `s3a://gold/kpi_meteo_period` ; `f1d652375c584ee7ad2d0c4c1037cae9` | Mesures zone/période | 28 290 lignes ; contrôle indépendant |
| Cube météo | `s3a://gold/cube_meteo_monthly` ; `9f45f4341e7a41ff922299efcee8c8ac` | Détail et sous-totaux | 2 018 lignes ; contrôle indépendant |
| Features et splits | [build_features.py](machine_learning/features/build_features.py), [split_temporal.py](machine_learning/training/split_temporal.py) | Dataset causal | 394 065 train, 131 715 validation, 131 355 test |
| Modèles et sélection | [build_pipeline.py](machine_learning/training/build_pipeline.py), [evaluate.py](machine_learning/evaluation/evaluate.py) | Comparaison et gel GBT quick | PR-AUC test 0,7527 ; F1 0,7023 |
| Suivi ML | [tracking.py](machine_learning/evaluation/tracking.py) ; run `9793d15c59a54a299b98cba7e920c8a1` | Traçabilité | Run et modèle relus indépendamment |
| Vigilance | `s3a://gold/fact_vigilance` ; `r37d7_20261207_full_01` | Replay 2025 | 131 400 faits ; manifeste complet |
| Exposition routière | [road_vigilance_kpis.py](analytics/road_vigilance_kpis.py) ; `r3road_20261207_01` | Exposition potentielle | 5 655 lignes zone, 377 période ; manifeste complet |
| Contrôle routier | [test_road_vigilance_kpis.py](tests/unit/test_road_vigilance_kpis.py) | Doubles comptes et agrégations | Tests synthétiques ; relecture réelle indépendante |
| Transmission | [CONTRAT_R4.md](machine_learning/inference/CONTRAT_R4.md) | Schémas, filtres et lecture | Contrat publié ; restauration R4 à vérifier |

Les commits de référence sont `914d641` et `ab23253` pour les premiers
incréments, `d3084da` pour les pipelines R3, `bf8449f` pour le transfert réel,
`879b9a8` pour l'exposition routière et `36f5c92` pour l'accès à la branche.
Les preuves détaillées et limites figurent dans le
[rapport R3 final](analytics/RAPPORT_R3_FINAL.md) et le
[rapport réel](machine_learning/inference/RAPPORT_R37_REEL.md).

## 15. Transmission de R3 vers R4

R4 récupère le code depuis la branche dédiée :

```bash
git fetch origin
git switch --track origin/feature/r3-analytics-ml
```

Si la branche locale existe déjà : `git switch feature/r3-analytics-ml`, puis
`git pull --ff-only`. Les données ne sont pas dans Git. Deux archives sont à
transmettre séparément : `r4_handoff_bf8449f_20261207.zip` pour les quatre
tables météo et vigilance, et `r4_handoff_osm_r3_20261207_v2.zip` pour les
tables OSM et d'exposition. Ne pas utiliser la première archive OSM incomplète.
Elles ne contiennent ni secrets, ni modèle ML, ni base MLflow.

Chaque archive contient un `README_R4.md`, les fichiers Delta dont `_delta_log`,
un inventaire, des empreintes SHA-256 et un script de restauration. R4 doit
configurer son propre MinIO, vérifier les empreintes, choisir un préfixe vide et
suivre le README de l'archive ; le script refuse un préfixe occupé. Après copie,
configurer Spark/Delta/S3A en UTC et adapter les chemins au préfixe choisi.
La restauration chez R4 n'est pas encore attestée par les rapports locaux.

Exemple de lecture, après restauration des tables aux chemins correspondants :

```python
kpi = spark.read.format('delta').load('s3a://gold/kpi_meteo_period')
kpi.filter("run_id = 'f1d652375c584ee7ad2d0c4c1037cae9' AND period_type = 'month'").show()
```

Pour le cube, sélectionner `9f45f4341e7a41ff922299efcee8c8ac` et un seul
`grouping_id`. Pour la vigilance, sélectionner `r37d7_20261207_full_01` avec
son manifeste `complete`. Pour l'exposition, choisir `r3road_20261207_01`,
un seul type de période, le snapshot et le rayon. Les clés, schémas et requêtes
SQL sont dans le [contrat R4](machine_learning/inference/CONTRAT_R4.md). Les
chemins de cet exemple doivent être adaptés si l'archive est restaurée sous un
préfixe isolé. La connexion du dashboard et ses contrôles restent à R4.

## 16. Technologies et compétences mobilisées

Python et PySpark servent aux transformations et contrôles ; Spark SQL au cube ;
Spark MLlib aux pipelines de classification. Delta Lake fournit le journal et
les opérations MERGE ; MinIO et Hadoop S3A le stockage objet ; MLflow le suivi
des expériences. Great Expectations, GeoPandas et Shapely sont utilisés par les
traitements qualité et spatiaux R2 réutilisés. Docker isole les exécutions Linux ;
Git et GitHub assurent le versionnement du code et de la documentation.

Ce travail mobilise la modélisation décisionnelle, les agrégations distribuées,
la validation temporelle, l'évaluation de classification, la traçabilité,
l'intégration spatiale et la rédaction de contrats de données.

## 17. Limites et perspectives

- Les réanalyses historiques ne prouvent pas que chaque valeur était disponible
  à l'heure de décision. Le replay n'est pas une prévision opérationnelle.
- Le réseau OSM de novembre 2026 est projeté sur 2025 : l'existence historique
  de chaque tronçon n'est pas établie. Le buffer de 10 km est une hypothèse.
- La météo est associée à une zone, pas mesurée en chaque point de route ; une
  exposition potentielle ne démontre ni fermeture, ni accident, ni danger réel.
- Le GBT quick n'a pas fait l'objet d'une optimisation exhaustive ; sa
  généralisation et la calibration de ses probabilités restent à étudier.
- Les seuils météorologiques sont expérimentaux. La surveillance des dérives,
  une validation sur des données futures et des sources disponibles à t sont
  nécessaires avant tout usage opérationnel.
- La restauration chez R4, le dashboard et les vérifications de son environnement
  sont des étapes distinctes. Les volumes MinIO et le stockage MLflow ne suivent
  pas automatiquement le code Git.

## 18. Conclusion personnelle

Ma contribution relie les données Silver du groupe à des tables décisionnelles,
à un protocole ML temporel traçable et à une simulation de vigilance historique.
J'ai appris à distinguer la qualité du code, la validation sur données réelles et
les limites d'interprétation, notamment pour les réanalyses et le réseau routier.
Les livrables R3 sont documentés pour R4 ; leur transfert effectif et la lecture
par le dashboard doivent encore être confirmés dans l'environnement destinataire.

*Sources géographiques : © OpenStreetMap contributors, ODbL ; extrait Geofabrik.
Source météo : Open-Meteo. Ce projet pédagogique n'émet aucun avis officiel.*
