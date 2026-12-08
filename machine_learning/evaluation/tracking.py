"""Suivi MLflow optionnel ; aucun serveur ni stockage n'est créé à l'import."""
import importlib.metadata
import json
import platform


def _version(package):
    try:
        return importlib.metadata.version(package)
    except importlib.metadata.PackageNotFoundError:
        return "absent"


def log_validation_runs(frozen, reports, tracking_uri, experiment_name, spark_version):
    """Journalise une exécution par algorithme et retourne leurs identifiants MLflow."""
    if not tracking_uri or not experiment_name:
        raise ValueError("tracking_uri et experiment_name sont obligatoires")
    try:
        import mlflow
    except ImportError as exc:
        raise RuntimeError("MLflow est absent de l'environnement Python") from exc
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(experiment_name)
    runs = {}
    for name, report in reports.items():
        with mlflow.start_run(run_name=name) as run:
            params = {"algorithm": name, "python_version": platform.python_version(), "spark_version": spark_version,
                      "pyspark_version": _version("pyspark"), "delta_spark_version": _version("delta-spark"),
                      "mlflow_version": _version("mlflow") if _version("mlflow") != "absent" else _version("mlflow-skinny"),
                      "train_period": "2021-2023", "validation_period": "2024", "test_period": "2025",
                      "source_model": frozen.source_model, "precip_threshold_mm": frozen.precip_threshold_mm,
                      "gust_threshold_kmh": frozen.gust_threshold_kmh, "dataset_provenance": frozen.dataset_provenance,
                      "selected_algorithm": frozen.algorithm, "selected_decision_threshold": frozen.threshold,
                      "threshold_rule": "max_validation_f1_then_nearest_0.5_then_lower",
                      "model_rule": "max_validation_pr_auc_then_algorithm_name"}
            params.update({"classifier_" + k: json.dumps(v, sort_keys=True, default=str) for k, v in report["classifier_params"].items()})
            mlflow.log_params(params)
            mlflow.log_metric("training_seconds", report["training_seconds"])
            for split, counts in report["class_counts"].items():
                for label, count in counts.items():
                    mlflow.log_metric(f"{split}_class_{label}", count)
                mlflow.log_metric(f"{split}_rows", sum(counts.values()))
            metrics = report["selected_threshold_metrics"]
            if metrics:
                for key, value in metrics.items():
                    if value is not None:
                        mlflow.log_metric("validation_" + key, value)
                mlflow.log_dict({k: metrics[k] for k in ("tp", "fp", "tn", "fn")}, "validation_confusion_matrix.json")
            mlflow.log_dict(report["validation_grid"], "validation_threshold_grid.json")
            mlflow.set_tag("selected", str(name == frozen.algorithm).lower())
            mlflow.set_tag("model_saved_and_reloaded", "false")
            runs[name] = run.info.run_id
    return runs


def save_and_verify_model(model, path):
    """Essaye une sauvegarde neuve et sa relecture ; conserve toute erreur native."""
    try:
        from pyspark.ml import PipelineModel
        model.write().save(path)
        PipelineModel.load(path)
        return {"verified": True, "path": path, "error": None}
    except Exception as exc:
        return {"verified": False, "path": path, "error": f"{type(exc).__name__}: {exc}"}


def log_final_test(tracking_uri, run_id, result):
    """Ajoute le rapport test au run choisi, sans modifier les mesures de validation."""
    try:
        from mlflow.tracking import MlflowClient
    except ImportError as exc:
        raise RuntimeError("MLflow est absent de l'environnement Python") from exc
    client = MlflowClient(tracking_uri=tracking_uri)
    run = client.get_run(run_id)
    if run.data.tags.get("selected") != "true":
        raise ValueError("Le run ne correspond pas au modèle sélectionné")
    if run.data.tags.get("test_evaluated") == "true":
        raise ValueError("Le test final est déjà enregistré pour ce run")
    if (result.get("split") != "test" or result.get("algorithm") != run.data.params.get("algorithm") or
        result.get("dataset_provenance") != run.data.params.get("dataset_provenance") or
        float(result["metrics"]["threshold"]) != float(run.data.params["selected_decision_threshold"])):
        raise ValueError("Le rapport test ne correspond pas à la sélection gelée")
    for key, value in result["metrics"].items():
        if value is not None:
            client.log_metric(run_id, "test_" + key, value)
    client.log_dict(run_id, result, "final_test_report.json")
    client.set_tag(run_id, "test_evaluated", "true")
