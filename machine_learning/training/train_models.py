"""Entraîner trois modèles sur train et comparer uniquement sur validation."""
import argparse
import json
import math
import time
from pathlib import Path

from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.sql import functions as F, types as T

from common.spark_session import get_spark
from machine_learning.features.build_features import NUMERIC_FEATURES, CATEGORICAL_FEATURES
from machine_learning.training.build_pipeline import build_pipeline
from machine_learning.training.split_temporal import assign_temporal_split

ALGORITHMS = ("logistic_regression", "random_forest", "gbt")
MODEL_COLUMNS = NUMERIC_FEATURES + CATEGORICAL_FEATURES + ["label"]
AUDIT_COLUMNS = ["split", "training_eligible", "valid_time_utc", "label_horizon_end_utc",
                 "data_type", "source_model", "precip_threshold_mm", "gust_threshold_kmh"]


def validate_schema(df):
    required = set(MODEL_COLUMNS + AUDIT_COLUMNS)
    missing = required - set(df.columns)
    if missing:
        raise ValueError(f"Colonnes absentes : {sorted(missing)}")
    for name in NUMERIC_FEATURES + ["label", "precip_threshold_mm", "gust_threshold_kmh"]:
        if not isinstance(df.schema[name].dataType, T.NumericType):
            raise ValueError(f"Colonne numérique attendue : {name}")
    for name in CATEGORICAL_FEATURES + ["split", "data_type", "source_model"]:
        if not isinstance(df.schema[name].dataType, T.StringType):
            raise ValueError(f"Colonne texte attendue : {name}")
    if not isinstance(df.schema["training_eligible"].dataType, T.BooleanType):
        raise ValueError("training_eligible doit être booléen")
    for name in ("valid_time_utc", "label_horizon_end_utc"):
        if not isinstance(df.schema[name].dataType, T.TimestampType):
            raise ValueError(f"Timestamp attendu : {name}")


def prepare_train_validation(df):
    """N'exécute aucune action sur les lignes du split test ; vérifie les contrats R3.3."""
    df.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    validate_schema(df)
    candidate = df.filter(F.col("split").isin("train", "validation") &
                          (F.col("training_eligible") == True) & F.col("label").isNotNull())
    checked = assign_temporal_split(candidate.withColumnRenamed("split", "_input_split"))
    invalid = ((F.col("split") != F.col("_input_split")) | F.col("valid_time_utc").isNull() |
               ~F.col("data_type").eqNullSafe(F.lit("historical")) | F.col("source_model").isNull() |
               (F.length(F.trim("source_model")) == 0) | F.col("zone_id").isNull() |
               (F.length(F.trim("zone_id")) == 0) |
               (F.col("valid_time_utc") != F.date_trunc("hour", F.col("valid_time_utc"))) |
               ~F.col("label_horizon_end_utc").eqNullSafe(F.col("valid_time_utc") + F.expr("INTERVAL 3 HOURS")) |
               ~F.col("label").isin(0, 1))
    for name in ("precip_threshold_mm", "gust_threshold_kmh"):
        c = F.col(name).cast("double")
        invalid = invalid | c.isNull() | F.isnan(c) | (F.abs(c) == float("inf")) | (c <= 0)
    for name in NUMERIC_FEATURES:
        c = F.col(name).cast("double")
        invalid = invalid | F.coalesce(F.abs(c) == float("inf"), F.lit(False))
    if checked.filter(F.coalesce(invalid, F.lit(True))).limit(1).count():
        raise ValueError("Entrée admissible invalide : classe, provenance ou frontière temporelle")
    if checked.groupBy("zone_id", "valid_time_utc", "source_model").count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError("Clé météo dupliquée")
    if checked.select("source_model", "precip_threshold_mm", "gust_threshold_kmh").distinct().limit(2).count() > 1:
        raise ValueError("Un seul modèle source et une seule paire de seuils sont requis")
    train = checked.filter(F.col("split") == "train")
    validation = checked.filter(F.col("split") == "validation")
    counts = {"train": {0: 0, 1: 0}, "validation": {0: 0, 1: 0}}
    for row in checked.groupBy("split", "label").count().collect():
        counts[row["split"]][int(row["label"])] = row["count"]
    if not counts["train"][0] or not counts["train"][1]:
        raise ValueError("Train doit contenir les deux classes 0 et 1")
    if sum(counts["validation"].values()) == 0:
        raise ValueError("Validation est vide")
    missing_train = train.agg(*[F.count(F.when(F.col(name).isNotNull() & ~F.isnan(F.col(name).cast("double")), 1)).alias(name)
                                for name in NUMERIC_FEATURES]).first().asDict()
    absent = [name for name, count in missing_train.items() if count == 0]
    if absent:
        raise ValueError(f"Imputation impossible : colonnes train entièrement manquantes : {absent}")
    def project(frame):
        return frame.select(*[F.col(name).cast("double").alias(name) for name in NUMERIC_FEATURES],
                            *[F.col(name) for name in CATEGORICAL_FEATURES],
                            F.col("label").cast("double").alias("label"))
    return project(train), project(validation), counts


def validation_metrics(predictions, counts):
    """Métriques initiales ; NULL lorsque le dénominateur ou PR-AUC est indéfini."""
    row = predictions.agg(
        F.count(F.when((F.col("label") == 1) & (F.col("prediction") == 1), 1)).alias("tp"),
        F.count(F.when((F.col("label") == 0) & (F.col("prediction") == 1), 1)).alias("fp"),
        F.count(F.when((F.col("label") == 1) & (F.col("prediction") == 0), 1)).alias("fn"),
    ).first()
    tp, fp, fn = row.tp, row.fp, row.fn
    precision = tp / (tp + fp) if tp + fp else None
    recall = tp / (tp + fn) if tp + fn else None
    f1 = 2 * tp / (2 * tp + fp + fn) if 2 * tp + fp + fn else None
    pr_auc = (BinaryClassificationEvaluator(labelCol="label", rawPredictionCol="rawPrediction", metricName="areaUnderPR")
              .evaluate(predictions) if counts[0] and counts[1] else None)
    if pr_auc is not None and not math.isfinite(pr_auc):
        pr_auc = None
    return {"pr_auc": pr_auc, "precision": precision, "recall": recall, "f1": f1}


def select_model(reports):
    """Sélection provisoire par PR-AUC validation uniquement ; aucune sélection si indéfinie."""
    eligible = [(name, data["validation_metrics"]["pr_auc"]) for name, data in reports.items()
                if data["validation_metrics"]["pr_auc"] is not None and math.isfinite(data["validation_metrics"]["pr_auc"])]
    return sorted(eligible, key=lambda item: (-item[1], item[0]))[0][0] if eligible else None


def train_and_compare(df, quick=False, seed=42, max_depth=None, num_trees=None, max_iter=None):
    train, validation, counts = prepare_train_validation(df)
    models, reports = {}, {}
    for name in ALGORITHMS:
        pipeline = build_pipeline(name, quick=quick, seed=seed, max_depth=max_depth, num_trees=num_trees, max_iter=max_iter)
        start = time.perf_counter()
        model = pipeline.fit(train)
        duration = time.perf_counter() - start
        predictions = model.transform(validation)
        classifier = pipeline.getStages()[-1]
        params = {param.name: value for param, value in classifier.extractParamMap().items()}
        reports[name] = {"classifier_params": params, "training_seconds": duration,
                         "class_counts": counts, "validation_metrics": validation_metrics(predictions, counts["validation"])}
        models[name] = model
    return {"models": models, "reports": reports, "selected_by_validation_pr_auc": select_model(reports)}


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--input", required=True, help="Chemin Delta du dataset R3.3")
    p.add_argument("--quick", action="store_true")
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--max-depth", type=int)
    p.add_argument("--num-trees", type=int)
    p.add_argument("--max-iter", type=int)
    p.add_argument("--model-output-root", help="Nouveau répertoire pour les modèles Spark, facultatif")
    p.add_argument("--report-file", help="Nouveau fichier JSON local pour paramètres, effectifs et mesures")
    args = p.parse_args()
    spark = get_spark("train_mllib_models")
    try:
        result = train_and_compare(spark.read.format("delta").load(args.input), args.quick, args.seed,
                                   args.max_depth, args.num_trees, args.max_iter)
        report = json.dumps({k: v for k, v in result.items() if k != "models"}, indent=2, ensure_ascii=False, allow_nan=False)
        print(report)
        if args.report_file:
            with Path(args.report_file).open("x", encoding="utf-8") as handle:
                handle.write(report + "\n")
        if args.model_output_root:
            for name, model in result["models"].items():
                model.write().save(args.model_output_root.rstrip("/") + "/" + name)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
