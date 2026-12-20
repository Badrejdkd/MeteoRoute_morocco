"""Comparaison finale des trois modèles MLlib et d'une baseline de persistance sur le test 2025.

Protocole (CDC §6.5, §6.6, §10.1) :
- chaque modèle est entraîné sur 2021–2023 uniquement ;
- son seuil de décision est choisi sur la validation 2024 uniquement (F1 maximal, règle R3) ;
- il est ensuite évalué une seule fois sur 2025, sans nouvel ajustement.

Le modèle retenu par R3 (GBT gelé, choisi sur la PR-AUC de validation) n'est pas modifié :
ce rapport ajoute, pour la comparaison, les métriques test de LogisticRegression et de
RandomForest, ainsi qu'une règle naïve de persistance (« la condition observée à t continue »).

Exemple (conteneur d'outils) :
    docker compose run --rm ingestion /opt/spark/bin/spark-submit --master "local[2]" \\
        --driver-memory 4g machine_learning/evaluation/compare_final_test.py

Suivi MLflow : si MLFLOW_TRACKING_URI est défini (http://mlflow:5000 dans les conteneurs),
la comparaison est enregistrée dans l'expérience « meteoroute_comparaison_2025 » : un run
parent (protocole, rapports) et un run enfant par modèle (paramètres, métriques
validation/test, matrice de confusion). Un rapport déjà produit s'enregistre sans Spark :
    docker compose run --rm ingestion python3 -m machine_learning.evaluation.compare_final_test \\
        --log-existing artifacts/final_comparison_2025
"""
import argparse
from datetime import datetime, timezone
import json
import math
import os
from pathlib import Path
import time

from pyspark.ml.functions import array_to_vector
from pyspark.sql import functions as F

from analytics.build_facts import FACT_TABLE
from machine_learning.evaluation.evaluate import (DEFAULT_THRESHOLDS, FrozenSelection, choose_threshold,
                                                  evaluate_final_test, evaluate_grid)
from machine_learning.features.build_features import build_dataset
from machine_learning.training.build_pipeline import build_pipeline
from machine_learning.training.train_models import ALGORITHMS, prepare_train_validation

PERSISTENCE = "persistence"
DEFAULT_OUTPUT = "/opt/meteoroute/artifacts/final_comparison_2025"
# Résultat test publié par R3 pour le GBT gelé (rapport RAPPORT_R37_REEL.md), pour contrôle.
R3_GBT_TEST_PR_AUC = 0.7527221219
METRIC_KEYS = ("pr_auc", "precision", "recall", "f1", "tp", "fp", "tn", "fn")
NAMES = {"logistic_regression": "LogisticRegression", "random_forest": "RandomForestClassifier",
         "gbt": "GBTClassifier", PERSISTENCE: "Persistance (baseline)"}
DEFAULT_EXPERIMENT = "meteoroute_comparaison_2025"
REPORT_JSON = "comparison_2025.json"
REPORT_MD = "comparison_2025.md"


def load_dataset(spark, fact_table, gust_threshold_kmh, precip_threshold_mm, source_model):
    """Jeu complet 2021–2025 (train, validation, test) construit avec le code R3 inchangé."""
    fact = spark.read.format("delta").load(fact_table).filter(
        (F.col("valid_time_utc") >= F.lit("2021-01-01").cast("timestamp")) &
        (F.col("valid_time_utc") < F.lit("2026-01-01").cast("timestamp")))
    return build_dataset(fact, gust_threshold_kmh, precip_threshold_mm, source_model)


def eligible(df, split):
    return df.filter((F.col("split") == split) & F.col("training_eligible") & F.col("label").isNotNull())


def persistence_predictions(df):
    """Score de persistance : dépassement observé à t, rapporté aux seuils du label.

    score = min(1, max(pluie_t / seuil_pluie, rafale_t / seuil_rafale)) ; alerte si score >= 1,
    c'est-à-dire si un seuil est déjà dépassé à l'heure de décision. Valeur absente = 0.
    """
    precip = F.coalesce(F.col("precipitation_mm").cast("double"), F.lit(0.0)) / F.col("precip_threshold_mm")
    gust = F.coalesce(F.col("wind_gusts_kmh").cast("double"), F.lit(0.0)) / F.col("gust_threshold_kmh")
    score = F.least(F.lit(1.0), F.greatest(F.lit(0.0), precip, gust))
    vector = array_to_vector(F.array(F.lit(1.0) - score, score))
    return df.select(F.col("label").cast("double").alias("label"),
                     vector.alias("probability"), vector.alias("rawPrediction"))


def summarize(metrics):
    return {k: metrics.get(k) for k in METRIC_KEYS}


def classifier_params(model):
    """Hyperparamètres effectifs du classifieur (dernière étape du pipeline), en texte JSON."""
    classifier = model.stages[-1]
    return {param.name: json.dumps(value, sort_keys=True, default=str)
            for param, value in classifier.extractParamMap().items()}


def compare_models(df, quick=True, seed=42, thresholds=DEFAULT_THRESHOLDS):
    """Entraîne LR, RF et GBT sur train, gèle chaque seuil sur validation, évalue une fois sur test."""
    train, validation, counts = prepare_train_validation(df)
    meta = (eligible(df, "train").select("source_model", "precip_threshold_mm", "gust_threshold_kmh").first())
    if meta is None:
        raise ValueError("Aucune ligne d'entraînement admissible")
    if not eligible(df, "test").limit(1).count():
        raise ValueError("Aucune ligne test 2025 admissible")
    results = {}
    for algorithm in ALGORITHMS:
        start = time.perf_counter()
        model = build_pipeline(algorithm, quick=quick, seed=seed).fit(train)
        seconds = time.perf_counter() - start
        grid = evaluate_grid(model.transform(validation), thresholds)
        choice = choose_threshold(grid)
        if choice is None:
            raise ValueError(f"Seuil de validation indéfini pour {algorithm}")
        # Gel : modèle et seuil fixés avant toute lecture de 2025.
        frozen = FrozenSelection(algorithm, model, choice["threshold"], meta.source_model,
                                 float(meta.precip_threshold_mm), float(meta.gust_threshold_kmh),
                                 "compare_final_test")
        test = evaluate_final_test(frozen, df)["metrics"]
        results[algorithm] = {"training_seconds": round(seconds, 1), "threshold": choice["threshold"],
                              "validation": summarize(choice), "test": summarize(test),
                              "classifier_params": classifier_params(model), "validation_grid": grid}
    # Baseline : aucune estimation, seuil fixe 1,0 (dépassement déjà observé à t).
    validation_rows = persistence_predictions(eligible(df, "validation"))
    test_rows = persistence_predictions(eligible(df, "test"))
    validation_grid = evaluate_grid(validation_rows, (1.0,))
    results[PERSISTENCE] = {"training_seconds": 0.0, "threshold": 1.0,
                            "validation": summarize(validation_grid[0]),
                            "test": summarize(evaluate_grid(test_rows, (1.0,))[0]),
                            "validation_grid": validation_grid}
    selected = max(ALGORITHMS, key=lambda a: (results[a]["validation"]["pr_auc"] or -1.0, a == "gbt"))
    return {"class_counts": counts, "selected_on_validation": selected, "models": results}


def fmt(value, digits=4):
    if value is None or (isinstance(value, float) and not math.isfinite(value)):
        return "—"
    return f"{value:.{digits}f}".replace(".", ",") if isinstance(value, float) else f"{value:,}".replace(",", " ")


def to_markdown(report):
    names = NAMES
    lines = [
        "# Comparaison finale sur le test 2025",
        "",
        f"Généré le {report['generated_at_utc']} à partir de `{report['fact_table']}`. "
        f"Seuils du label : pluie ≥ {fmt(report['precip_threshold_mm'], 1)} mm/h ou rafales ≥ "
        f"{fmt(report['gust_threshold_kmh'], 1)} km/h entre t+1 et t+3 h.",
        "",
        "Chaque modèle est entraîné sur 2021–2023, son seuil est choisi sur la validation 2024, "
        "puis il est évalué une seule fois sur 2025. Modèle sélectionné sur la PR-AUC de validation : "
        f"**{names[report['selected_on_validation']]}**.",
        "",
        "| Modèle | Seuil | PR-AUC validation | PR-AUC test | Précision test | Rappel test | F1 test | TP | FP | TN | FN |",
        "|---|---|---|---|---|---|---|---|---|---|---|",
    ]
    for key in (*ALGORITHMS, PERSISTENCE):
        r = report["models"][key]
        v, t = r["validation"], r["test"]
        lines.append(f"| {names[key]} | {fmt(r['threshold'], 1)} | {fmt(v['pr_auc'])} | {fmt(t['pr_auc'])} | "
                     f"{fmt(t['precision'])} | {fmt(t['recall'])} | {fmt(t['f1'])} | {fmt(t['tp'])} | "
                     f"{fmt(t['fp'])} | {fmt(t['tn'])} | {fmt(t['fn'])} |")
    gbt = report["models"]["gbt"]["test"]["pr_auc"]
    if gbt is not None:
        gap = abs(gbt - R3_GBT_TEST_PR_AUC)
        lines += ["", f"Contrôle : PR-AUC test du GBT réentraîné = {fmt(gbt)} ; valeur publiée par R3 = "
                  f"{fmt(R3_GBT_TEST_PR_AUC)} (écart {fmt(gap)}). Un écart non nul vient d'un fait Gold "
                  "différent de celui de R3 (autre version Delta ou autre poste)."]
    lines += ["", "La persistance n'est pas un modèle ML : elle sert de référence minimale. "
              "Sa PR-AUC repose sur un score borné (dépassement observé à t rapporté au seuil)."]
    return "\n".join(lines) + "\n"


def _finite_metrics(prefix, values):
    return {f"{prefix}_{k}": float(v) for k, v in values.items()
            if isinstance(v, (int, float)) and not isinstance(v, bool) and math.isfinite(v)}


def log_to_mlflow(report, tracking_uri, experiment_name=DEFAULT_EXPERIMENT):
    """Enregistre un rapport de comparaison : un run parent et un run enfant par modèle.

    Ne réentraîne rien et ne relit pas 2025 : seules les valeurs du rapport sont journalisées.
    Les modèles eux-mêmes ne sont pas sauvegardés dans MLflow (tag model_logged=false).
    """
    if not tracking_uri:
        raise ValueError("URI MLflow absente : définir MLFLOW_TRACKING_URI ou --mlflow-uri")
    try:
        import mlflow
    except ImportError as exc:
        raise RuntimeError("MLflow est absent de l'environnement Python") from exc
    mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(experiment_name)
    selected = report["selected_on_validation"]
    common = {"train_period": "2021-2023", "validation_period": "2024", "test_period": "2025",
              "fact_table": report.get("fact_table"), "source_model": report.get("source_model"),
              "precip_threshold_mm": report.get("precip_threshold_mm"),
              "gust_threshold_kmh": report.get("gust_threshold_kmh"),
              "seed": report.get("seed"), "quick_hyperparameters": report.get("quick")}
    stamp = str(report.get("generated_at_utc", "")).replace(" UTC", "").replace(" ", "_")
    children = {}
    with mlflow.start_run(run_name=f"comparaison_2025_{stamp}".rstrip("_")) as parent:
        mlflow.log_params({**common, "model_rule": "max_validation_pr_auc",
                           "threshold_rule": "max_validation_f1_then_nearest_0.5_then_lower",
                           "selected_on_validation": selected})
        mlflow.set_tags({"meteoroute.stage": "comparaison_finale_2025", "selected_model": NAMES[selected],
                         "report_generated_at_utc": str(report.get("generated_at_utc"))})
        selected_test = report["models"][selected]["test"]
        mlflow.log_metrics(_finite_metrics("selected_test", selected_test))
        gbt = report["models"].get("gbt", {}).get("test", {}).get("pr_auc")
        if gbt is not None:
            mlflow.log_metric("gbt_test_pr_auc_gap_vs_r3", abs(gbt - R3_GBT_TEST_PR_AUC))
        mlflow.log_dict(report, REPORT_JSON)
        mlflow.log_text(to_markdown(report), REPORT_MD)
        for key in (*ALGORITHMS, PERSISTENCE):
            result = report["models"][key]
            with mlflow.start_run(run_name=NAMES[key], nested=True) as child:
                params = {**common, "algorithm": key, "decision_threshold": result["threshold"],
                          "model_family": "baseline_persistance" if key == PERSISTENCE else "spark_mllib"}
                params.update({"classifier_" + k: v for k, v in result.get("classifier_params", {}).items()})
                mlflow.log_params(params)
                mlflow.log_metrics({"training_seconds": float(result["training_seconds"]),
                                    **_finite_metrics("validation", result["validation"]),
                                    **_finite_metrics("test", result["test"])})
                mlflow.set_tags({"selected_on_validation": str(key == selected).lower(),
                                 "baseline": str(key == PERSISTENCE).lower(), "model_logged": "false",
                                 "test_evaluated_once": "true"})
                mlflow.log_dict({k: result["test"][k] for k in ("tp", "fp", "tn", "fn")}, "test_confusion_matrix.json")
                if result.get("validation_grid"):
                    mlflow.log_dict(result["validation_grid"], "validation_threshold_grid.json")
                children[key] = child.info.run_id
    return {"parent": parent.info.run_id, "models": children}


def _log_or_explain(report, args, report_dir):
    try:
        ids = log_to_mlflow(report, args.mlflow_uri, args.mlflow_experiment)
    except Exception as exc:
        raise SystemExit(f"Journalisation MLflow impossible ({type(exc).__name__}: {exc}). Les rapports restent "
                         f"dans {report_dir} ; une fois le serveur démarré (docker compose --profile ml up -d), "
                         f"relancer avec --log-existing {report_dir}") from exc
    print(f"MLflow : expérience « {args.mlflow_experiment} », run parent {ids['parent']}", flush=True)
    for key, run_id in ids["models"].items():
        print(f"  {NAMES[key]:<24} run {run_id}", flush=True)


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--fact-table", default=FACT_TABLE)
    p.add_argument("--source-model", default="best_match")
    p.add_argument("--precip-threshold-mm", type=float, default=10.0)
    p.add_argument("--gust-threshold-kmh", type=float, default=50.0)
    p.add_argument("--seed", type=int, default=42)
    p.add_argument("--full", action="store_true", help="Hyperparamètres complets (défaut : réglages quick de R3)")
    p.add_argument("--output-dir", default=DEFAULT_OUTPUT, help="Dossier nouveau ; refusé s'il existe déjà")
    p.add_argument("--mlflow-uri", default=os.environ.get("MLFLOW_TRACKING_URI"),
                   help="Serveur MLflow (défaut : MLFLOW_TRACKING_URI ; vide = pas de suivi)")
    p.add_argument("--mlflow-experiment", default=DEFAULT_EXPERIMENT)
    p.add_argument("--no-mlflow", action="store_true", help="Ne rien enregistrer dans MLflow")
    p.add_argument("--log-existing", metavar="DOSSIER",
                   help=f"Enregistrer dans MLflow le {REPORT_JSON} d'un dossier existant, sans Spark ni recalcul")
    args = p.parse_args()
    if args.no_mlflow:
        args.mlflow_uri = None
    if args.log_existing:
        report_dir = Path(args.log_existing)
        if not (report_dir / REPORT_JSON).is_file():
            raise SystemExit(f"{report_dir / REPORT_JSON} introuvable : indiquer le dossier d'une comparaison existante")
        report = json.loads((report_dir / REPORT_JSON).read_text(encoding="utf-8"))
        _log_or_explain(report, args, report_dir)
        return
    output = Path(args.output_dir)
    output.mkdir(parents=True, exist_ok=False)  # une seule évaluation test par dossier

    from common.spark_session import get_spark
    spark = get_spark("compare_final_test")
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    try:
        df = load_dataset(spark, args.fact_table, args.gust_threshold_kmh,
                          args.precip_threshold_mm, args.source_model).cache()
        report = compare_models(df, quick=not args.full, seed=args.seed)
        report.update({"generated_at_utc": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M UTC"),
                       "fact_table": args.fact_table, "source_model": args.source_model,
                       "precip_threshold_mm": args.precip_threshold_mm,
                       "gust_threshold_kmh": args.gust_threshold_kmh, "quick": not args.full, "seed": args.seed})
        (output / REPORT_JSON).write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
        markdown = to_markdown(report)
        (output / REPORT_MD).write_text(markdown, encoding="utf-8")
        print(markdown, flush=True)
        print(f"Rapports écrits dans {output}", flush=True)
    finally:
        spark.stop()
    if args.mlflow_uri:
        _log_or_explain(report, args, output)


if __name__ == "__main__":
    main()
