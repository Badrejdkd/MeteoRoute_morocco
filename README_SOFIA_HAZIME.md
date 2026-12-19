# MeteoRoute Morocco — R4 : Orchestration, Visualisation et Monitoring

**Auteur : Sofia HAZIME**  
**Branche :** `feature/r4-sofia-orchestration-viz`  
**Projet :** Big Data — EMSI  
**Date :** Décembre 2026

## 1. Présentation de la contribution R4

La contribution R4 assure l'intégration, l'orchestration, la visualisation et la supervision des différentes composantes du projet MeteoRoute Morocco.

Elle exploite les données météorologiques, géographiques et les résultats de Machine Learning produits par les autres membres de l'équipe afin de proposer une interface décisionnelle interactive et un environnement d'exécution supervisé.

### Répartition des responsabilités

| Responsable | Rôle | Contribution |
|---|---|---|
| Badre El Mouden | R1 | Ingestion des données |
| Douae Kouchih | R2 | Lakehouse et SIG |
| Yasser Hadli | R3 | Analytics et Machine Learning |
| Sofia Hazime | R4 | Orchestration, visualisation, monitoring et intégration |

## 2. Architecture technique

La contribution R4 s'intègre dans une architecture Big Data organisée selon le modèle Medallion : Bronze, Silver et Gold.

```text
R1 - Ingestion des données
            |
            v
       Bronze Layer
            |
            v
R2 - Transformation et SIG
            |
            v
       Silver Layer
            |
            v
R3 - Analytics et Machine Learning
            |
            v
        Gold Layer
            |
            v
R4 - Orchestration et Visualisation
      |          |          |
   Airflow   Streamlit   Monitoring
      |                     |
    Spark          Prometheus / Grafana
```

### Technologies utilisées

| Technologie | Utilisation |
|---|---|
| Apache Airflow 2.11.0 | Orchestration des traitements |
| Apache Spark 3.5.5 | Traitement distribué et validation |
| Delta Lake | Stockage des tables analytiques |
| MinIO / SILO | Stockage objet compatible S3 |
| PostgreSQL | Métadonnées Airflow |
| Streamlit | Interface décisionnelle interactive |
| Pandas | Manipulation des données |
| Prometheus | Collecte des métriques |
| Grafana | Visualisation des métriques |
| StatsD Exporter | Exposition des métriques Airflow |
| Docker Compose | Déploiement des services |
| Python | Développement et tests |
| Git / GitHub | Gestion des versions |

## 3. Intégration des données R3

L'intégration repose sur les archives historiques fournies par R3.

Les archives ont été vérifiées, extraites puis restaurées dans le bucket Gold du stockage objet.

### Archives utilisées

- `r4_handoff_bf8449f_20261207`
- `r4_handoff_osm_r3_20261207`

La restauration a permis d'intégrer 43 objets correspondant à 10 tables Delta Lake.

### Tables exploitées par le dashboard

| Table | Nombre de lignes |
|---|---:|
| kpi_meteo_period | 28 290 |
| cube_meteo_monthly | 2 018 |
| fact_vigilance | 131 400 |
| fact_vigilance_manifest | 1 |
| Exposition routière par zone | 5 655 |
| Exposition routière par période | 377 |
| Manifeste routier | 1 |

Les données sont chargées directement depuis le stockage objet.

Des filtres sont appliqués sur les identifiants d'exécution, les périodes, les niveaux d'agrégation et les manifestes de complétude afin d'éviter les doubles comptages et l'exploitation de résultats incomplets.

## 4. Orchestration avec Apache Airflow

Deux DAGs ont été développés dans le cadre de la contribution R4.

### 4.1. DAG gold_analytics

Fichier :

`orchestration/airflow/dags/gold_analytics.py`

Ce DAG orchestre les traitements analytiques de la couche Gold après disponibilité du dataset Silver météorologique.

```text
build_dimensions
       |
       v
build_facts
       |
       v
build_kpis
       |
       v
build_cube
```

Les traitements sont exécutés à travers SparkSubmitOperator.

Le DAG est correctement reconnu par Airflow et ne présente aucune erreur d'importation. Son exécution complète sur les données Silver de production reste à valider.

### 4.2. DAG ml_vigilance

Fichier :

`orchestration/airflow/dags/ml_vigilance.py`

Ce DAG assure la validation des résultats historiques du modèle de vigilance fourni par R3.

Il exécute le script :

`machine_learning/inference/validate_r4.py`

Les vérifications portent sur :

- La disponibilité des résultats historiques.
- La complétude du manifeste.
- Le nombre total d'observations.
- Le nombre de zones météorologiques.
- La distribution des classes prédites.

### 4.3. Résultats de l'exécution

Exécution réussie le 19 décembre 2026.

```text
VALIDATION R4 - VIGILANCE HISTORIQUE

Run : r37d7_20261207_full_01
Nombre de lignes : 131400
Nombre de zones : 15

predicted_class | count
1               | 7253
0               | 124147

VALIDATION_R4_OK
```

| Indicateur | Résultat |
|---|---|
| Statut du DAG | SUCCESS |
| Statut de la tâche | SUCCESS |
| Code de retour | 0 |
| Durée de la tentative réussie | 82 secondes |
| Observations validées | 131 400 |
| Zones météorologiques | 15 |
| Classe 0 | 124 147 |
| Classe 1 | 7 253 |
| Proportion de vigilance prédite | 5,52 % |

Ces résultats correspondent à une simulation historique et ne constituent pas des alertes routières opérationnelles.

## 5. Dashboard Streamlit

Une application interactive a été développée afin de faciliter l'exploitation des données de la couche Gold.

### 5.1. Vue générale

- Indicateurs clés de performance.
- Cartographie des zones météorologiques.
- Synthèse des observations.
- Filtres temporels et géographiques.

### 5.2. Météorologie

- Analyse des indicateurs météorologiques.
- Comparaison des zones.
- Évolution temporelle.
- Analyse des phénomènes météorologiques intenses.

### 5.3. Cube analytique

- Exploration multidimensionnelle.
- Agrégations mensuelles.
- Comparaison des indicateurs par zone et période.
- Sélection du niveau d'agrégation.

### 5.4. Vigilance ML

- Visualisation des classes prédites.
- Analyse des probabilités de vigilance.
- Distribution des résultats.
- Exploration temporelle et géographique.

### 5.5. Exposition routière

- Analyse des segments routiers exposés.
- Comparaison des zones et des périodes.
- Exploitation des résultats géographiques OpenStreetMap.
- Visualisation des indicateurs d'exposition.

### 5.6. Qualité des données

- Vérification de la disponibilité des tables.
- Contrôle des manifestes.
- Vérification de la complétude des résultats.
- Présentation des informations relatives aux exécutions.

### 5.7. Sécurisation des accès

Le dashboard utilise un compte de lecture dédié au stockage objet.

Une politique personnalisée `dashboard-gold-read` a été configurée afin de permettre la lecture des objets du bucket Gold sans nécessiter les identifiants administrateur.

Les paramètres de connexion sont fournis par les variables d'environnement.

## 6. Monitoring et observabilité

### 6.1. Prometheus

Prometheus assure la collecte centralisée des métriques techniques des services.

Sept cibles de supervision sont configurées :

- Prometheus.
- MinIO.
- Airflow via StatsD Exporter.
- Kafka Exporter.
- Apache NiFi.
- Spark Master.
- Spark Streaming.

La collecte a été vérifiée pour Prometheus et MinIO. La validation simultanée des autres cibles reste à effectuer lorsque les services correspondants sont actifs.

### 6.2. Grafana

Un dashboard personnalisé de supervision a été développé.

Fichier :

`monitoring/grafana/dashboards/meteoroute-monitoring.json`

Le dashboard permet notamment de visualiser :

- Le nombre de cibles configurées.
- Le nombre de services accessibles.
- Le nombre de services indisponibles.
- L'état individuel des services.
- L'historique de disponibilité.
- Les métriques de collecte Prometheus.

## 7. Optimisation des ressources

Des optimisations ont été apportées afin de faciliter l'exécution sur un ordinateur disposant de ressources limitées.

### Configuration Airflow

| Paramètre | Valeur |
|---|---:|
| Parallelism | 2 |
| Max active tasks per DAG | 1 |
| Parsing processes | 1 |

### Configuration Spark du DAG ML

| Paramètre | Avant | Après |
|---|---:|---:|
| Driver memory | 2 Go | 1 Go |
| Executor memory | 1 Go | 1 Go |
| Spark cores max | 2 | 1 |
| Shuffle partitions | 8 | 4 |
| Retries | 1 | 0 |

Ces modifications réduisent les ressources configurées pour le traitement Spark.

L'exécution ML réussie a été réalisée avec la configuration Spark initiale. La configuration optimisée a été enregistrée et importée sans erreur, mais doit encore faire l'objet d'un test d'exécution complet.

## 8. Tests d'intégration

Un ensemble de tests automatisés a été développé dans :

`dashboard/test_integration.py`

Les tests couvrent :

- Le chargement des KPI météorologiques.
- Les agrégations journalières et mensuelles.
- Le chargement du cube analytique.
- La validation des observations ML.
- Le nombre de zones.
- Les probabilités prédites.
- La cohérence des classes de vigilance.
- Les données d'exposition routière.
- La cohérence des manifestes.
- L'unicité des zones géographiques.

### Commande d'exécution

```bash
docker compose exec dashboard python -m unittest -v test_integration
```

### Résultat obtenu

```text
Ran 12 tests in 2.248s

OK
```

**Taux de réussite : 100 % (12/12 tests).**

Ces tests valident les données historiques restaurées et leur intégration dans le dashboard.

## 9. Structure des fichiers R4

```text
MeteoRoute_morocco/
|
|-- dashboard/
|   |-- app.py
|   |-- data_loader.py
|   |-- test_integration.py
|   |-- zones.csv
|
|-- orchestration/
|   |-- airflow/
|       |-- dags/
|           |-- gold_analytics.py
|           |-- ml_vigilance.py
|
|-- machine_learning/
|   |-- inference/
|       |-- validate_r4.py
|
|-- monitoring/
|   |-- grafana/
|       |-- dashboards/
|           |-- meteoroute-monitoring.json
|
|-- docker-compose.yml
|-- README_SOFIA_HAZIME.md
```

## 10. Guide de démarrage

### 10.1. Prérequis

- Docker Desktop.
- Docker Compose.
- Git.
- Fichier `.env` configuré à partir de `.env.example`.
- Images Docker nécessaires construites.
- Archives R3 restaurées dans MinIO.

### 10.2. Démarrage du stockage

```bash
docker compose up -d
```

### 10.3. Démarrage de l'orchestration

```bash
docker compose --profile batch --profile orchestration up -d
```

### 10.4. Vérification des DAGs

```bash
docker compose exec airflow-scheduler airflow dags list
```

```bash
docker compose exec airflow-scheduler airflow dags list-import-errors
```

### 10.5. Exécution du DAG ML

```bash
docker compose exec airflow-scheduler airflow dags unpause ml_vigilance
```

```bash
docker compose exec airflow-scheduler airflow dags trigger ml_vigilance
```

### 10.6. Démarrage du dashboard

```bash
docker compose --profile viz up -d dashboard
```

### 10.7. Démarrage du monitoring

```bash
docker compose --profile monitoring up -d prometheus grafana
```

### 10.8. Interfaces disponibles

| Service | Adresse locale |
|---|---|
| Streamlit | http://localhost:8501 |
| Airflow | http://localhost:8088 |
| Spark Master | http://localhost:18080 |
| Spark Worker | http://localhost:8081 |
| MinIO Console | http://localhost:9001 |
| Prometheus | http://localhost:9090 |
| Grafana | http://localhost:3000 |

### 10.9. Gestion des ressources

Sur une machine disposant de peu de mémoire, il est recommandé de démarrer les services par groupes fonctionnels plutôt que de lancer toute l'architecture simultanément.

```bash
docker stats --no-stream
```

L'arrêt des services peut être effectué sans supprimer les volumes persistants.

Ne pas utiliser `docker compose down -v` si les données doivent être conservées.

## 11. Difficultés rencontrées et solutions

| Difficulté | Solution apportée |
|---|---|
| Accès refusé aux tables Gold | Création d'une politique de lecture dédiée |
| Saturation potentielle des ressources | Réduction du parallélisme et des ressources Spark |
| Interruptions des tâches Airflow | Redémarrage contrôlé et vérification des logs |
| Erreur de configuration YAML | Correction et validation Docker Compose |
| Risque de double comptage | Filtrage des périodes et niveaux d'agrégation |
| Résultats potentiellement incomplets | Contrôle des manifestes |
| Supervision des services | Centralisation des métriques avec Prometheus et Grafana |

## 12. Bilan de validation

| Livrable | Statut |
|---|---|
| Restauration des archives R3 | Validé |
| Lecture des tables Delta Lake | Validé |
| Dashboard Streamlit | Réalisé |
| Six pages analytiques | Réalisées |
| DAG gold_analytics | Développé et importé |
| DAG ml_vigilance | Exécution réussie |
| Tests d'intégration | 12/12 réussis |
| Configuration Prometheus | Réalisée |
| Dashboard Grafana | Réalisé |
| Optimisation Airflow | Appliquée |
| Optimisation Spark | Appliquée, exécution à confirmer |

## 13. Limites et perspectives

Les prochaines étapes concernent :

- L'exécution complète du pipeline Gold à partir des données Silver de production.
- La validation de toutes les cibles Prometheus avec les services actifs.
- La validation des nouveaux paramètres Spark optimisés.
- L'automatisation des tests d'intégration.
- L'amélioration de la gestion des alertes techniques.
- Le déploiement sur une infrastructure disposant de ressources adaptées.

Les résultats de vigilance sont issus de données historiques. Ils ne doivent pas être interprétés comme des prévisions opérationnelles ou des décisions de fermeture de routes.

Les données routières OpenStreetMap proviennent d'un instantané du 30 novembre 2026 utilisé rétrospectivement pour l'analyse historique de 2025.

Crédits : © OpenStreetMap contributors — ODbL ; Geofabrik.

## 14. Conclusion

La contribution R4 fournit une couche d'intégration, d'orchestration, de visualisation et de supervision pour MeteoRoute Morocco.

Elle permet d'exploiter les résultats analytiques et historiques produits par les autres membres de l'équipe à travers une interface interactive, des workflows Airflow et des outils de monitoring.

La réussite des 12 tests d'intégration et de l'exécution du DAG ML démontre la capacité de cette contribution à exploiter et valider les résultats historiques de la couche Gold.

**Sofia HAZIME — R4 : Orchestration, Visualisation, Monitoring et Intégration.**
