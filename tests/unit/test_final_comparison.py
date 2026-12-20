"""Comparaison finale LR / RF / GBT / persistance sur données synthétiques (aucun accès Delta/MinIO)."""
import json
import sys
import types

import pytest

pytest.importorskip("pyspark")
from pyspark.sql import functions as F

from analytics.build_facts import resolve_forecast_table
from machine_learning.evaluation.compare_final_test import (NAMES, PERSISTENCE, compare_models, log_to_mlflow,
                                                            persistence_predictions, to_markdown)
from machine_learning.evaluation.evaluate import DEFAULT_THRESHOLDS, evaluate_grid
from machine_learning.features.build_features import NUMERIC_FEATURES
from machine_learning.training.train_models import ALGORITHMS

SIZES = {"train": 60, "validation": 30, "test": 30}
STARTS = {"train": "2023-02-01 00:00:00", "validation": "2024-02-01 00:00:00", "test": "2025-02-01 00:00:00"}


@pytest.fixture(scope="module")
def dataset(spark):
    """Label = 1 une heure sur trois ; la pluie observée à t dépasse le seuil exactement quand label = 1."""
    frames = []
    for split, size in SIZES.items():
        frame = (spark.range(size)
                 .withColumn("split", F.lit(split))
                 .withColumn("valid_time_utc", F.lit(STARTS[split]).cast("timestamp") + F.expr("id * INTERVAL 1 HOUR")))
        frames.append(frame)
    df = frames[0].unionByName(frames[1]).unionByName(frames[2])
    label = (F.col("id") % 3 == 0).cast("double")
    df = (df.withColumn("label", label)
          .withColumn("label_horizon_end_utc", F.col("valid_time_utc") + F.expr("INTERVAL 3 HOURS"))
          .withColumn("zone_id", F.when(F.col("id") % 2 == 0, "CAS").otherwise("FES"))
          .withColumn("season", F.lit("winter"))
          .withColumn("data_type", F.lit("historical")).withColumn("source_model", F.lit("best_match"))
          .withColumn("precip_threshold_mm", F.lit(10.0)).withColumn("gust_threshold_kmh", F.lit(50.0))
          .withColumn("training_eligible", F.lit(True)).withColumn("future_complete_hours", F.lit(3)))
    for i, name in enumerate(NUMERIC_FEATURES):
        value = F.col("label") * 2 + (F.col("id") % 5).cast("double") / 10 + F.lit(i / 1000)
        if name == "precipitation_mm":
            value = F.col("label") * 12.0 + (F.col("id") % 4).cast("double")  # 12–15 si label = 1, 0–3 sinon
        if name == "wind_gusts_kmh":
            value = F.lit(20.0)
        df = df.withColumn(name, value)
    return df.cache()


@pytest.fixture(scope="module")
def report(dataset):
    return compare_models(dataset, quick=True, seed=42)


def test_compare_models_freezes_on_validation_and_scores_test_once(dataset, report):
    assert set(report["models"]) == set(ALGORITHMS) | {PERSISTENCE}
    assert report["selected_on_validation"] in ALGORITHMS
    positives = dataset.filter((F.col("split") == "test") & (F.col("label") == 1)).count()
    for name in ALGORITHMS:
        result = report["models"][name]
        assert result["threshold"] in DEFAULT_THRESHOLDS
        test = result["test"]
        assert test["tp"] + test["fp"] + test["tn"] + test["fn"] == SIZES["test"]
        assert test["tp"] + test["fn"] == positives
        assert test["pr_auc"] is None or 0 <= test["pr_auc"] <= 1
    baseline = report["models"][PERSISTENCE]
    assert baseline["threshold"] == 1.0
    assert (baseline["test"]["precision"], baseline["test"]["recall"], baseline["test"]["f1"]) == (1.0, 1.0, 1.0)
    markdown = to_markdown({**report, "generated_at_utc": "test", "fact_table": "synthétique",
                            "precip_threshold_mm": 10.0, "gust_threshold_kmh": 50.0})
    assert "Persistance (baseline)" in markdown and markdown.count("\n| ") == 5  # en-tête + 4 lignes


def test_persistence_uses_either_threshold(spark):
    rows = [(1.0, 0.0, 55.0, 10.0, 50.0), (0.0, 4.0, 10.0, 10.0, 50.0), (1.0, None, None, 10.0, 50.0)]
    df = spark.createDataFrame(rows, "label double, precipitation_mm double, wind_gusts_kmh double, "
                                     "precip_threshold_mm double, gust_threshold_kmh double")
    metrics = evaluate_grid(persistence_predictions(df), (1.0,))[0]
    assert (metrics["tp"], metrics["fp"], metrics["tn"], metrics["fn"]) == (1, 0, 1, 1)


def test_no_test_rows_is_refused(dataset):
    with pytest.raises(ValueError, match="test 2025"):
        compare_models(dataset.filter(F.col("split") != "test"), quick=True)


def test_forecast_table_is_optional_only_when_asked(monkeypatch):
    assert resolve_forecast_table(None, None, optional=True) is None
    assert resolve_forecast_table(None, "s3a://silver/meteo_forecast", optional=False) == "s3a://silver/meteo_forecast"
    exists = {"value": False}
    fake = types.ModuleType("delta.tables")
    fake.DeltaTable = types.SimpleNamespace(isDeltaTable=lambda spark, path: exists["value"])
    monkeypatch.setitem(sys.modules, "delta", types.ModuleType("delta"))
    monkeypatch.setitem(sys.modules, "delta.tables", fake)
    assert resolve_forecast_table(None, "s3a://silver/meteo_forecast", optional=True) is None
    exists["value"] = True
    assert resolve_forecast_table(None, "s3a://silver/meteo_forecast", optional=True) == "s3a://silver/meteo_forecast"


def test_log_to_mlflow_records_parent_and_one_run_per_model(report, tmp_path, monkeypatch):
    pytest.importorskip("mlflow")
    from mlflow.tracking import MlflowClient
    monkeypatch.setenv("MLFLOW_ALLOW_FILE_STORE", "true")  # stockage fichier local, sans serveur
    # Aller-retour JSON : même chemin que --log-existing sur un comparison_2025.json écrit sur disque.
    saved = json.loads(json.dumps({**report, "generated_at_utc": "2026-12-20 16:30 UTC",
                                   "fact_table": "s3a://gold/fact_meteo_hourly", "source_model": "best_match",
                                   "precip_threshold_mm": 10.0, "gust_threshold_kmh": 50.0,
                                   "quick": True, "seed": 42}))
    uri = (tmp_path / "tracking").as_uri()
    ids = log_to_mlflow(saved, uri, "test_comparaison")
    client = MlflowClient(tracking_uri=uri)
    selected = saved["selected_on_validation"]
    parent = client.get_run(ids["parent"])
    assert parent.data.tags["selected_model"] == NAMES[selected]
    assert parent.data.metrics["selected_test_tp"] == saved["models"][selected]["test"]["tp"]
    assert {a.path for a in client.list_artifacts(ids["parent"])} >= {"comparison_2025.json", "comparison_2025.md"}
    assert set(ids["models"]) == set(ALGORITHMS) | {PERSISTENCE}
    for key, run_id in ids["models"].items():
        run = client.get_run(run_id)
        result = saved["models"][key]
        assert run.data.tags["mlflow.parentRunId"] == ids["parent"]
        assert run.data.tags["selected_on_validation"] == str(key == selected).lower()
        assert float(run.data.params["decision_threshold"]) == result["threshold"]
        assert run.data.metrics["test_tp"] == result["test"]["tp"]
        assert run.data.metrics["validation_f1"] == pytest.approx(result["validation"]["f1"])
        artifacts = {a.path for a in client.list_artifacts(run_id)}
        assert {"test_confusion_matrix.json", "validation_threshold_grid.json"} <= artifacts
    assert "classifier_maxIter" in client.get_run(ids["models"]["gbt"]).data.params
    assert client.get_run(ids["models"][PERSISTENCE]).data.params["model_family"] == "baseline_persistance"


def test_log_to_mlflow_requires_a_tracking_uri(report):
    with pytest.raises(ValueError, match="URI MLflow"):
        log_to_mlflow(report, None)
