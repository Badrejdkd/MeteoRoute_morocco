"""Replay historique ML et publication Delta par run complet, sans entraînement."""
from datetime import datetime, timezone
import math

from pyspark.ml import PipelineModel
from pyspark.ml.classification import LogisticRegressionModel, RandomForestClassificationModel, GBTClassificationModel
from pyspark.ml.feature import ImputerModel, StringIndexerModel, OneHotEncoderModel, VectorAssembler, StandardScalerModel
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F, types as T

from analytics.gold_utils import merge_delta, set_utc, validate_keys
from common.spark_session import table_exists
from machine_learning.evaluation.evaluate import FrozenSelection
from machine_learning.features.build_features import build_features, NUMERIC_FEATURES, CATEGORICAL_FEATURES
from machine_learning.features.build_labels import prepare_history

FACT_KEY = ["run_id", "zone_id", "decision_time_utc"]
MODEL_CLASSES = {"logistic_regression": LogisticRegressionModel,
                 "random_forest": RandomForestClassificationModel, "gbt": GBTClassificationModel}


def _text(value, name):
    if not isinstance(value, str) or not value.strip():
        raise ValueError(f"{name} est obligatoire")
    return value


def validate_model(selection):
    """Accepte uniquement un PipelineModel conforme au pipeline R3.4 sélectionné."""
    if not isinstance(selection, FrozenSelection) or not isinstance(selection.model, PipelineModel):
        raise ValueError("Sélection gelée et PipelineModel entraîné obligatoires")
    if selection.algorithm not in MODEL_CLASSES or not math.isfinite(selection.threshold) or not 0 <= selection.threshold <= 1:
        raise ValueError("Algorithme ou seuil de décision invalide")
    if any(not math.isfinite(v) or v <= 0 for v in (selection.precip_threshold_mm, selection.gust_threshold_kmh)):
        raise ValueError("Seuils expérimentaux du label invalides")
    stages = selection.model.stages
    expected = ([ImputerModel, StringIndexerModel, OneHotEncoderModel, VectorAssembler, StandardScalerModel,
                 MODEL_CLASSES[selection.algorithm]] if selection.algorithm == "logistic_regression" else
                [ImputerModel, StringIndexerModel, OneHotEncoderModel, VectorAssembler, MODEL_CLASSES[selection.algorithm]])
    if len(stages) != len(expected) or any(not isinstance(stage, cls) for stage, cls in zip(stages, expected)):
        raise ValueError("Étapes du modèle incompatibles avec R3.4")
    imputed = [f"_imputed_{name}" for name in NUMERIC_FEATURES]
    indexed = [f"_indexed_{name}" for name in CATEGORICAL_FEATURES]
    encoded = [f"_encoded_{name}" for name in CATEGORICAL_FEATURES]
    if (stages[0].getInputCols() != NUMERIC_FEATURES or stages[0].getOutputCols() != imputed or
        stages[1].getInputCols() != CATEGORICAL_FEATURES or stages[1].getOutputCols() != indexed or
        stages[2].getInputCols() != indexed or stages[2].getOutputCols() != encoded or
        stages[3].getInputCols() != imputed + encoded or stages[-1].getFeaturesCol() != "features" or
        stages[-1].getPredictionCol() != "prediction" or stages[-1].getProbabilityCol() != "probability"):
        raise ValueError("Vecteur de features incompatible avec R3.4")
    expected_output = "_assembled_features" if selection.algorithm == "logistic_regression" else "features"
    if stages[3].getOutputCol() != expected_output:
        raise ValueError("Sortie de l'assembleur incompatible")
    if selection.algorithm == "logistic_regression" and (stages[4].getInputCol() != expected_output or stages[4].getOutputCol() != "features"):
        raise ValueError("Standardisation incompatible")
    _text(selection.source_model, "source_model")
    _text(selection.dataset_provenance, "provenance entraînement")


def build_fact_vigilance(fact, selection, *, run_id, model_id, model_version,
                         dataset_version, published_at_utc, mode="historical_replay"):
    """Reconstruit les features R3.3 depuis le fait météo et prédit les lignes complètes.

    Retourne (fait, compteurs) ; l'entrée peut contenir du forecast, toujours écarté.
    L'heure de publication est fournie une fois par l'appelant, stable lors d'un retry.
    """
    if mode != "historical_replay":
        raise ValueError("Inférence actualisée désactivée : disponibilité temporelle non prouvée")
    validate_model(selection)
    for name, value in (("run_id", run_id), ("model_id", model_id), ("model_version", model_version),
                        ("dataset_version", dataset_version)):
        _text(value, name)
    if not isinstance(published_at_utc, datetime) or published_at_utc.utcoffset() is None or published_at_utc.utcoffset().total_seconds() != 0:
        raise ValueError("published_at_utc doit être un datetime UTC avec fuseau")
    required = {"zone_id", "valid_time_utc", "data_type", "source_model", "quality_status", "fetched_at_utc"} | set(NUMERIC_FEATURES[:5])
    missing = required - set(fact.columns)
    if missing:
        raise ValueError(f"Colonnes météo absentes : {sorted(missing)}")
    if not isinstance(fact.schema["valid_time_utc"].dataType, T.TimestampType) or not isinstance(fact.schema["fetched_at_utc"].dataType, T.TimestampType):
        raise ValueError("Horodatages météo attendus en timestamp UTC")
    set_utc(fact.sparkSession)
    history = prepare_history(fact, selection.source_model)
    if not history.limit(1).count():
        raise ValueError("Aucun historique pour le modèle source sélectionné")
    features = build_features(history)
    counts = features.agg(F.count("*").alias("input_rows"),
                          F.count(F.when(F.col("feature_missing_count") > 0, 1)).alias("excluded_incomplete")).first().asDict()
    complete = features.filter(F.col("feature_missing_count") == 0)
    if counts["input_rows"] == counts["excluded_incomplete"]:
        raise ValueError("Aucune ligne avec features complètes")
    predictions = selection.model.transform(complete)
    scored = predictions.withColumn("_prob", vector_to_array("probability"))
    invalid = (F.col("prediction").isNull() | ~F.col("prediction").isin(0., 1.) |
               F.col("_prob").isNull() | (F.size("_prob") != 2) |
               F.col("_prob")[0].isNull() | F.isnan(F.col("_prob")[0]) | ~F.col("_prob")[0].between(0., 1.) |
               F.col("_prob")[1].isNull() | F.isnan(F.col("_prob")[1]) |
               ~F.col("_prob")[1].between(0., 1.) | (F.abs(F.col("_prob")[0] + F.col("_prob")[1] - 1.) > 1e-9))
    if scored.filter(F.coalesce(invalid, F.lit(True))).limit(1).count():
        raise ValueError("Prédiction ou probabilité invalide")
    result = (scored.join(history.select("zone_id", "valid_time_utc", "fetched_at_utc"),
                          ["zone_id", "valid_time_utc"], "inner")
        .select("zone_id", F.col("valid_time_utc").alias("decision_time_utc"),
                (F.col("valid_time_utc") + F.expr("INTERVAL 1 HOUR")).alias("horizon_start_utc"),
                (F.col("valid_time_utc") + F.expr("INTERVAL 3 HOURS")).alias("horizon_end_utc"),
                F.col("prediction").cast("int").alias("model_prediction"),
                F.col("_prob")[1].cast("double").alias("positive_probability"),
                F.lit(float(selection.threshold)).alias("decision_threshold"),
                F.lit(float(selection.precip_threshold_mm)).alias("precip_threshold_mm"),
                F.lit(float(selection.gust_threshold_kmh)).alias("gust_threshold_kmh"),
                F.when(F.col("_prob")[1] >= F.lit(selection.threshold), 1).otherwise(0).cast("int").alias("predicted_class"),
                F.lit(selection.algorithm).alias("algorithm"), F.lit(model_id).alias("model_id"),
                F.lit(model_version).alias("model_version"), F.lit(dataset_version).alias("dataset_version"),
                F.lit(selection.dataset_provenance).alias("training_dataset_provenance"),
                F.col("source_model").alias("weather_source_model"), F.lit(mode).alias("data_type"),
                F.col("fetched_at_utc"), F.lit(None).cast("timestamp").alias("weather_issued_at_utc"),
                F.lit(run_id).alias("run_id"), F.lit(published_at_utc.astimezone(timezone.utc)).cast("timestamp").alias("published_at_utc")))
    validate_keys(result, FACT_KEY)
    counts["predicted_rows"] = counts["input_rows"] - counts["excluded_incomplete"]
    return result, counts


def _same_rows(left, right):
    columns = left.columns
    return not (left.select(*columns).exceptAll(right.select(*columns)).limit(1).count() or
                right.select(*columns).exceptAll(left.select(*columns)).limit(1).count())


def publish_run(fact, fact_path, manifest_path):
    """Publie sous un seul écrivain : faits puis marqueur complet, sans suppression.

    Les deux tables ne forment pas une transaction commune. Le lecteur doit joindre
    le manifeste ; un run déjà présent ne peut être repris qu'avec un contenu identique.
    """
    _text(fact_path, "fact_path")
    _text(manifest_path, "manifest_path")
    if fact_path == manifest_path:
        raise ValueError("Les chemins fait et manifeste doivent différer")
    validate_keys(fact, FACT_KEY)
    metadata_cols = ["run_id", "model_id", "model_version", "algorithm", "dataset_version",
                     "training_dataset_provenance", "weather_source_model", "data_type", "decision_threshold",
                     "precip_threshold_mm", "gust_threshold_kmh", "published_at_utc"]
    metadata = fact.select(*metadata_cols).distinct().limit(2).collect()
    if len(metadata) != 1:
        raise ValueError("Un run non vide et une provenance unique sont requis")
    run_id = metadata[0].run_id
    _text(run_id, "run_id")
    spark = fact.sparkSession
    expected_marker = (fact.select(*metadata_cols).distinct().withColumn("row_count", F.lit(fact.count()).cast("long"))
                       .withColumn("status", F.lit("complete")))
    existing = None
    if table_exists(spark, fact_path, "delta"):
        existing = spark.read.format("delta").load(fact_path).filter(F.col("run_id") == run_id)
        if existing.limit(1).count() and not _same_rows(fact, existing):
            raise ValueError("run_id déjà utilisé avec un autre contenu")
    if table_exists(spark, manifest_path, "delta"):
        marker = spark.read.format("delta").load(manifest_path).filter(F.col("run_id") == run_id)
        if marker.limit(1).count():
            if existing is None or not _same_rows(fact, existing) or not _same_rows(expected_marker, marker):
                raise ValueError("Run complet incohérent avec les faits")
            return
    merge_delta(fact, fact_path, " AND ".join(f"target.{k} = source.{k}" for k in FACT_KEY))
    written = spark.read.format("delta").load(fact_path).filter(F.col("run_id") == run_id)
    if not _same_rows(fact, written):
        raise ValueError("Vérification du run publié échouée ; aucun marqueur complet")
    merge_delta(expected_marker, manifest_path, "target.run_id = source.run_id")


def read_complete_run(spark, fact_path, manifest_path, run_id):
    """Interface R4 : ne retourne qu'un run complet identifié explicitement."""
    _text(run_id, "run_id")
    manifest = spark.read.format("delta").load(manifest_path).filter(F.col("run_id") == run_id)
    records = manifest.limit(2).collect()
    if len(records) != 1 or records[0].status != "complete":
        raise ValueError("Run absent, ambigu ou non complet")
    facts = spark.read.format("delta").load(fact_path).filter(F.col("run_id") == run_id)
    validate_keys(facts, FACT_KEY)
    if facts.count() != records[0].row_count:
        raise ValueError("Nombre de faits différent du manifeste")
    return facts
