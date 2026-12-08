"""Sélection sur validation et évaluation séparée du modèle gelé sur test."""
from dataclasses import dataclass
import math

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from machine_learning.training.split_temporal import assign_temporal_split
from machine_learning.training.train_models import (NUMERIC_FEATURES, CATEGORICAL_FEATURES,
    prepare_train_validation, select_model, train_and_compare, validate_schema)

DEFAULT_THRESHOLDS = (0.3, 0.4, 0.5, 0.6, 0.7)


def evaluate_grid(predictions, thresholds=DEFAULT_THRESHOLDS):
    """Métriques positives sur une grille ; PR-AUC calculée indépendamment du seuil."""
    thresholds = tuple(float(t) for t in thresholds)
    if not thresholds or len(set(thresholds)) != len(thresholds) or any(not math.isfinite(t) or not 0 <= t <= 1 for t in thresholds):
        raise ValueError("Grille de seuils invalide")
    scores = predictions.select("label", vector_to_array("probability")[1].alias("score"), "rawPrediction")
    bad = (F.col("label").isNull() | ~F.col("label").isin(0, 1) | F.col("score").isNull() |
           F.isnan("score") | (F.col("score") < 0) | (F.col("score") > 1))
    aggregates = [F.count(F.when(bad, 1)).alias("invalid"),
                  F.count(F.when(F.col("label") == 1, 1)).alias("positive"),
                  F.count(F.when(F.col("label") == 0, 1)).alias("negative")]
    for i, threshold in enumerate(thresholds):
        predicted = F.col("score") >= threshold
        for key, condition in (("tp", (F.col("label") == 1) & predicted),
                               ("fp", (F.col("label") == 0) & predicted),
                               ("tn", (F.col("label") == 0) & ~predicted),
                               ("fn", (F.col("label") == 1) & ~predicted)):
            aggregates.append(F.count(F.when(condition, 1)).alias(f"{key}_{i}"))
    row = scores.agg(*aggregates).first().asDict()
    if row["invalid"]:
        raise ValueError("Labels ou probabilités invalides")
    auc = None
    if row["positive"] and row["negative"]:
        auc = BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR").evaluate(scores)
        if not math.isfinite(auc):
            auc = None
    results = []
    for i, threshold in enumerate(thresholds):
        tp, fp, tn, fn = (row[f"{key}_{i}"] for key in ("tp", "fp", "tn", "fn"))
        results.append({"threshold": threshold, "pr_auc": auc, "tp": tp, "fp": fp, "tn": tn, "fn": fn,
                        "predicted_positive": tp + fp, "support_positive": tp + fn, "support_negative": tn + fp,
                        "precision": tp / (tp + fp) if tp + fp else None,
                        "recall": tp / (tp + fn) if tp + fn else None,
                        "f1": 2 * tp / (2 * tp + fp + fn) if 2 * tp + fp + fn else None})
    return results


def choose_threshold(grid):
    """F1 maximal ; égalité : seuil le plus proche de 0,5, puis le plus petit."""
    usable = [x for x in grid if x["f1"] is not None]
    return min(usable, key=lambda x: (-x["f1"], abs(x["threshold"] - .5), x["threshold"])) if usable else None


@dataclass(frozen=True)
class FrozenSelection:
    algorithm: str
    model: object
    threshold: float
    source_model: str
    precip_threshold_mm: float
    gust_threshold_kmh: float
    dataset_provenance: str


def select_on_validation(df, dataset_provenance, thresholds=DEFAULT_THRESHOLDS, **training_options):
    """Entraîne sur train, choisit sur validation ; ne lit pas les lignes test."""
    if not isinstance(dataset_provenance, str) or not dataset_provenance.strip():
        raise ValueError("La provenance du dataset est obligatoire")
    result = train_and_compare(df, **training_options)
    _, validation, counts = prepare_train_validation(df)
    metadata = (df.filter(F.col("split").isin("train", "validation") & F.col("training_eligible") & F.col("label").isNotNull())
                .select("source_model", "precip_threshold_mm", "gust_threshold_kmh").first())
    reports = result["reports"]
    for name, model in result["models"].items():
        grid = evaluate_grid(model.transform(validation), thresholds)
        reports[name]["validation_grid"] = grid
        reports[name]["selected_threshold_metrics"] = choose_threshold(grid)
        # Réutilise la règle de classement R3.4 avec la PR-AUC calculée ici.
        reports[name]["validation_metrics"]["pr_auc"] = grid[0]["pr_auc"]
    selected = select_model(reports)
    if selected is None or reports[selected]["selected_threshold_metrics"] is None:
        raise ValueError("Sélection impossible : PR-AUC ou F1 de validation indéfinie")
    choice = reports[selected]["selected_threshold_metrics"]
    frozen = FrozenSelection(selected, result["models"][selected], choice["threshold"], metadata.source_model,
                             float(metadata.precip_threshold_mm), float(metadata.gust_threshold_kmh), dataset_provenance)
    return frozen, reports


def evaluate_final_test(frozen, df):
    """Évalue le choix gelé sur test 2025 uniquement, sans fit ni recherche de seuil."""
    if not isinstance(frozen, FrozenSelection):
        raise TypeError("Une sélection gelée est requise")
    validate_schema(df)
    candidate = df.filter((F.col("split") == "test") & F.col("training_eligible") & F.col("label").isNotNull())
    checked = assign_temporal_split(candidate.withColumnRenamed("split", "_input_split"))
    invalid = (~F.col("split").eqNullSafe(F.lit("test")) | F.col("valid_time_utc").isNull() |
               (F.col("valid_time_utc") != F.date_trunc("hour", F.col("valid_time_utc"))) |
               ~F.col("label_horizon_end_utc").eqNullSafe(F.col("valid_time_utc") + F.expr("INTERVAL 3 HOURS")) |
               ~F.col("data_type").eqNullSafe(F.lit("historical")) | ~F.col("source_model").eqNullSafe(F.lit(frozen.source_model)) |
               ~F.col("precip_threshold_mm").eqNullSafe(F.lit(frozen.precip_threshold_mm)) |
               ~F.col("gust_threshold_kmh").eqNullSafe(F.lit(frozen.gust_threshold_kmh)) |
               F.col("zone_id").isNull() | (F.length(F.trim("zone_id")) == 0) | ~F.col("label").isin(0, 1))
    for name in NUMERIC_FEATURES:
        invalid = invalid | F.coalesce(F.abs(F.col(name).cast("double")) == float("inf"), F.lit(False))
    if checked.filter(F.coalesce(invalid, F.lit(True))).limit(1).count():
        raise ValueError("Test invalide : provenance, classe ou frontière temporelle")
    if checked.groupBy("zone_id", "valid_time_utc", "source_model").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("Clé météo dupliquée dans test")
    projected = checked.select(*[F.col(n).cast("double").alias(n) for n in NUMERIC_FEATURES],
                               *[F.col(n) for n in CATEGORICAL_FEATURES], F.col("label").cast("double").alias("label"))
    metrics = evaluate_grid(frozen.model.transform(projected), (frozen.threshold,))[0]
    if not metrics["support_positive"] + metrics["support_negative"]:
        raise ValueError("Test admissible vide")
    return {"split": "test", "algorithm": frozen.algorithm, "dataset_provenance": frozen.dataset_provenance, "metrics": metrics}
