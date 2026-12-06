# R3.3 — préparation du jeu ML historique

## Source et limites

Le point d'entrée lit par défaut `s3a://gold/fact_meteo_hourly`, issu de `silver/meteo_hourly`. Il sélectionne uniquement `data_type=historical` et un modèle (`best_match` par défaut). La clé utilisée est `(zone_id, valid_time_utc)` après sélection du modèle ; doublons, clés nulles, zone vide et heures non alignées bloquent le traitement. Les prévisions et leurs révisions ne sont jamais utilisées. R2 définit `temperature_c`, `relative_humidity_pct`, `precipitation_mm`, `wind_speed_kmh`, `wind_gusts_kmh` comme doubles et `weather_code` comme entier. Ce dernier n'est pas utilisé dans les features de cet incrément.

L'archive historique est une **réanalyse** et non une observation opérationnelle dont la disponibilité à l'heure t serait prouvée. Les fenêtres ci-dessous évitent l'utilisation directe du futur, mais ne prouvent pas que ces valeurs étaient disponibles en temps réel. Avant de prétendre à une inférence opérationnelle, définir les sources et leur disponibilité réelle ; le seul `fetched_at_utc` de la collecte archive n'est pas une heure de disponibilité à t.

## Labels et seuils

Pour chaque zone et t, rechercher exactement les instants t+1 h, t+2 h, t+3 h :

- `label=1` dès qu'une précipitation valide est `>= precip_threshold_mm` ou qu'une rafale valide est `>= gust_threshold_kmh` dans cet horizon. Une confirmation suffit même si une autre mesure ou heure manque.
- `label=0` seulement si les précipitations et rafales sont toutes valides pour chacune des trois heures et qu'aucun seuil n'est atteint.
- `label=NULL` dans les autres cas ; la ligne est exclue de l'apprentissage.

La pluie est fixée par défaut à **10 mm/h**, seuil expérimental de R3.2. Aucun seuil de rafales officiel ou issu d'une distribution réelle n'est fourni : `--gust-threshold-kmh` est **obligatoire**. `--profile-only` calcule sur la période 2021–2023 seulement les effectifs, minimum, maximum et percentiles approximatifs p50/p90/p99 ; examiner aussi les taux de classe et décider d'un seuil d'étude en évitant d'utiliser validation ou test pour l'ajuster. Une valeur n'est utilisable que si `quality_status=valid`, qu'elle est finie et non NULL ; humidité comprise entre 0 et 100, pluie/vents non négatifs. Zéro est admis ; les valeurs NULL ne sont jamais remplacées par zéro.

## Variables et valeurs manquantes

`NUMERIC_FEATURES` et `CATEGORICAL_FEATURES` dans `build_features.py` sont les listes autorisées pour MLlib. Les variables sont :

- les cinq variables météo à t ; leurs lags exacts à t−1 h, t−3 h et t−6 h ;
- somme et moyenne de pluie, moyennes de température, humidité et vitesse du vent, maximum de rafales sur **t−6 h à t−1 h** ;
- heure UTC, jour de semaine UTC (Spark : dimanche = 1), mois UTC, saison météorologique (`winter`, `spring`, `summer`, `autumn`) et `zone_id`.

Les fenêtres utilisent les secondes UTC, pas le rang des lignes. Les agrégats de six heures exigent six valeurs valides de la variable concernée ; sinon ils sont NULL. Les lags manquants restent NULL. `feature_missing_count` compte les valeurs absentes dans les listes de features et `training_eligible` n'est vrai que si toutes les features sont disponibles, le label est connu et le split est train/validation/test. Les features sont calculées avant le découpage : le contexte passé d'un ensemble précédent reste disponible au début du suivant. Aucun attribut routier OSM n'est ajouté.

`future_complete_hours`, `label_horizon_end_utc`, les seuils, `label` et les autres colonnes d'audit ne sont **pas des features**. Il ne faut jamais passer toutes les colonnes automatiquement à un `VectorAssembler` ; encoder `zone_id` et `season` en ajustant les transformations uniquement sur train au sprint suivant.

## Découpage et contrôles

`assign_temporal_split` produit `train` pour 2021–2023, `validation` pour 2024 et `test` pour 2025. Les trois dernières heures UTC de chaque ensemble sont marquées `embargo` : t+3 doit être strictement avant la frontière suivante. Les dates hors 2021–2025 sont `out_of_scope`. Aucun label qui traverse une frontière n'est admis, même si un événement positif était déjà confirmé plus tôt. Les lignes inconnues, incomplètes et en embargo restent visibles dans le DataFrame d'audit ; seule la sortie CLI filtre `training_eligible=true`.

`label_summary` donne effectifs et proportions positif/négatif/inconnu sur l'historique sélectionné ; `split_summary` donne, y compris pour un ensemble vide, effectifs, nombre de lignes admissibles et taux positifs. Examiner chaque split et les deux classes avant l'entraînement. `profile_training_gusts` ne calcule aucune statistique sur 2024–2025.

## Contrat du dataset

Une ligne par `(zone_id, valid_time_utc, source_model)`. `zone_id`, `data_type`, `source_model`, `season`, `split` : string ; `valid_time_utc` et `label_horizon_end_utc` : timestamp UTC ; cinq mesures météo, leurs quinze lags, six agrégats et deux seuils : double ; `hour_utc`, `day_of_week_utc`, `month_utc`, `feature_missing_count`, `label` : int ; `future_complete_hours` : long ; `training_eligible` : boolean. Dans le DataFrame d'audit, les features incomplètes et `label` peuvent être NULL ; la sortie Delta CLI contient seulement les lignes admissibles. Aucun emplacement de sortie par défaut n'est inventé : `--output` est obligatoire et doit être un nouveau chemin Delta (`errorifexists`).

## Exécution future

Depuis la racine, dans un environnement Spark/Delta configuré et avec le fait Gold accessible :

```powershell
python -m machine_learning.features.build_features --profile-only
python -m machine_learning.features.build_features --gust-threshold-kmh <seuil-etudie> --output <nouveau-chemin-delta>
```

Ces commandes ne peuvent pas être validées sur MinIO avant disponibilité des tables Gold et du stockage. Elles ne démarrent aucun entraînement. Les seuils, les effectifs et les taux calculés sur des données synthétiques ne sont pas des résultats réels.

## R3.4 — pipelines d'entraînement MLlib

`machine_learning/training/train_models.py` lit explicitement un dataset Delta R3.3. Il filtre les lignes admissibles et les labels connus, puis ne traite que `train` et `validation` ; `test` n'est ni transformé, ni évalué, ni utilisé pour sélectionner un modèle. Il vérifie les types, le caractère historique, le modèle source et la paire de seuils uniques, les doublons et les frontières UTC avec horizon de trois heures. Le train doit avoir les deux classes ; la validation doit être non vide. La comparaison par PR-AUC n'est pas disponible si validation ne contient qu'une classe.

Les trois `Pipeline` prennent uniquement `NUMERIC_FEATURES` et `CATEGORICAL_FEATURES` de R3.3, plus `label` comme cible. Ils ajustent sur train uniquement : imputation numérique par moyenne, `StringIndexer` alphabétique avec catégorie inconnue, `OneHotEncoder` avec catégories inconnues conservées, puis `VectorAssembler`. LogisticRegression utilise ensuite `StandardScaler` sans centrage et désactive la normalisation interne de l'algorithme ; les arbres ne sont pas standardisés. Les seuils, données futures, colonnes d'audit et identifiants techniques ne sont pas dans le vecteur. `zone_id` est une feature catégorielle explicitement prévue par R3.3. Une variable numérique entièrement absente de train bloque le traitement. Aucune pondération ou modification des distributions de classe n'est appliquée.

Paramètres par défaut : LogisticRegression 30 itérations, régularisation 0,01 et elastic net 0 ; RandomForest 12 arbres de profondeur 4 ; GBT 8 itérations, profondeur 4 ; `maxBins=64` pour les arbres et seed 42. `--quick` réduit à 3 itérations pour LogisticRegression et GBT, 3 arbres pour RandomForest et profondeur 2. `--max-iter`, `--num-trees`, `--max-depth` et `--seed` permettent de modifier ces limites. `--max-iter` s'applique à LogisticRegression et GBT. Le rapport renvoie paramètres des classifieurs, effectifs par classe, temps de fit et métriques initiales de validation : PR-AUC, précision, rappel et F1. Les métriques indéfinies sont `null`. La sélection provisoire par PR-AUC de validation ne représente pas une sélection finale ni une performance réelle.

### Tests Windows isolés

Depuis la racine, avec l'environnement Python 3.11 R3 déjà créé :

```powershell
$r3Env = Join-Path $env:USERPROFILE 'meteoroute-r3-venv'
& (Join-Path $r3Env 'Scripts/python.exe') -m pip install numpy==1.26.4
$env:SPARK_HOME = Join-Path $r3Env 'Lib/site-packages/pyspark'
$env:PYSPARK_PYTHON = Join-Path $r3Env 'Scripts/python.exe'
$env:PYSPARK_DRIVER_PYTHON = $env:PYSPARK_PYTHON
$env:SPARK_LOCAL_IP = '127.0.0.1'
$env:PYSPARK_SUBMIT_ARGS = '--driver-memory 2g pyspark-shell'
& $env:PYSPARK_PYTHON -m pytest tests/unit/test_ml_training.py -q -p no:cacheprovider
```

Les tests entraînent de très petits modèles sur données synthétiques ; ils n'établissent aucune performance métier. Aucun accès à MinIO ou Delta n'est requis.

### Entraînement ultérieur sur données réelles

Après récupération et validation de Gold, profiler les rafales sur 2021–2023, fixer un seuil expérimental, puis créer le dataset R3.3 sur un chemin Delta nouveau. Dans l'environnement Linux Spark/Delta/S3A configuré du projet, lancer par exemple :

```powershell
docker compose run --rm --no-deps ingestion /opt/spark/bin/spark-submit --master "local[2]" --driver-memory 2g machine_learning/training/train_models.py --input "s3a://CHEMIN_DU_DATASET_R3_3" --quick
```

Remplacer le chemin par celui effectivement choisi ; ne pas démarrer l'infrastructure complète pour ce seul job. `--model-output-root` permet de sauvegarder chaque `PipelineModel` dans un nouveau sous-répertoire, sans écraser de modèle existant ; `--report-file` enregistre le rapport JSON dans un nouveau fichier local. Les écritures et sauvegardes Spark n'ont pas été validées sur ce poste : Hadoop NativeIO Windows a précédemment bloqué la relecture Delta locale. Les véritables volumes Silver/Gold et leur contenu doivent être établis avant exécution. Les réanalyses historiques ne démontrent pas la disponibilité opérationnelle des valeurs à l'heure de décision.

## R3.5 — évaluation, sélection et suivi

`select_on_validation` réutilise l'entraînement R3.4 et applique les trois modèles à la même validation 2024 admissible. La classe positive est celle du label expérimental R3.3. Pour chaque seuil de la grille par défaut `0.3, 0.4, 0.5, 0.6, 0.7`, la prédiction est positive si sa probabilité est supérieure ou égale au seuil. Sont fournis TP, FP, TN, FN, le nombre de prédictions positives, les effectifs des deux classes, précision `TP/(TP+FP)`, rappel `TP/(TP+FN)` et F1 `2TP/(2TP+FP+FN)`. Un dénominateur nul donne `None`. La PR-AUC Spark est calculée à partir du score brut, indépendamment du seuil ; elle est `None` si une classe manque. Aucun résultat synthétique ne constitue une performance réelle.

Le seuil de chaque modèle maximise F1 sur validation ; en cas d'égalité, on retient le seuil le plus proche de 0,5, puis le plus petit. Cette règle ne garantit ni précision ni rappel minimaux ; examiner toute la grille pour arbitrer le compromis. Le modèle est choisi par PR-AUC de validation maximale, puis par nom en cas d'égalité, comme en R3.4. Si PR-AUC ou F1 du gagnant est indéfinie, la sélection échoue explicitement. Le choix retourné est un `FrozenSelection` immuable en mémoire : modèle entraîné, seuil, provenance et seuils des labels. Le modèle Spark encapsulé reste un objet mutable ; ne pas le modifier après sélection. Ce gel n'est pas une sauvegarde durable ni un verrou contre des appels manuels répétés.

`evaluate_final_test` n'accepte que cette sélection et les lignes test 2025 admissibles, vérifie les clés, l'horizon et la provenance, puis calcule les métriques au seuil déjà choisi, sans réentraîner ni sélectionner. Garder le résultat test distinct et ne pas utiliser 2025 pour choisir ou ajuster quoi que ce soit. Le contrôle technique ne peut pas empêcher un utilisateur de recommencer une expérience ; une procédure de gouvernance et un dataset versionné sont nécessaires pour une évaluation finale unique.

`log_validation_runs` crée un run MLflow par modèle, avec paramètres effectifs du classifieur, versions, effectifs, provenance fournie par l'appelant, métriques et artefacts JSON de confusion et grille. La seed est enregistrée lorsqu'elle est un paramètre effectif du classifieur. `log_final_test` ajoute le rapport test au run sélectionné et refuse une seconde journalisation dans ce run ; cela n'empêche pas la création d'un autre run. Une URI locale `file:///...` permet un suivi sans serveur ; une URI HTTP(S) permet de viser un serveur MLflow configuré séparément. `MlflowClient(tracking_uri=uri).get_run(run_id)` consulte un run ; les identifiants sont renvoyés par `log_validation_runs`. `mlflow-skinny` suffit pour le client ; l'interface `mlflow ui` exige une installation MLflow complète. Le suivi des métriques **ne sauvegarde pas le modèle**. `save_and_verify_model` tente une écriture dans un nouveau chemin et une relecture ; seul `verified=True` confirme les deux. En cas d'erreur, elle est conservée dans le résultat et un répertoire partiel peut subsister.

Exemple d'utilisation dans une session Spark configurée Delta/MinIO, après validation et versionnement du jeu R3.3 :

```python
from machine_learning.evaluation.evaluate import select_on_validation, evaluate_final_test
from machine_learning.evaluation.tracking import log_validation_runs, log_final_test, save_and_verify_model

dataset = spark.read.format('delta').load(DATASET_PATH)  # chemin réel choisi et vérifié
frozen, validation_reports = select_on_validation(dataset, dataset_provenance=DATASET_VERSION, quick=True)
runs = log_validation_runs(frozen, validation_reports, TRACKING_URI, EXPERIMENT_NAME, spark.version)
# Vérifier et archiver le choix avant de consulter 2025.
model_status = save_and_verify_model(frozen.model, NEW_MODEL_PATH)
test_report = evaluate_final_test(frozen, dataset)
log_final_test(TRACKING_URI, runs[frozen.algorithm], test_report)
```

`DATASET_VERSION` doit identifier de façon vérifiable le chemin et la version/instantané du dataset ; aucune preuve automatique de son contenu n'est calculée. Les chemins et URI ci-dessus sont à fournir explicitement. Les écritures Delta, MinIO et la sauvegarde/relecture Spark restent à valider dans l'environnement cible. Le seuil de rafales reste à déterminer sur 2021–2023 avant de générer les labels réels.

Pour reproduire les tests R3.5, configurer le venv et les variables Spark comme indiqué plus haut, installer `pandas` dans ce venv pour les fonctions de vecteurs Spark et, pour le test de suivi local facultatif, `mlflow-skinny`, puis lancer :

```powershell
& $env:PYSPARK_PYTHON -m pytest tests/unit/test_ml_evaluation.py -q -p no:cacheprovider
```
