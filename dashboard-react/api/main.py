"""API de lecture Gold pour l'interface React de MeteoRoute Morocco.

Reprend la logique du tableau de bord Streamlit (dashboard/data_loader.py et dashboard/app.py) :
mêmes tables Delta, mêmes runs validés, mêmes contrôles. Les agrégations sont faites ici,
côté serveur, pour n'envoyer au navigateur que de petits résultats JSON.
"""
import io
import math
import os
import time
from pathlib import Path

import pandas as pd
from deltalake import DeltaTable
from fastapi import FastAPI, HTTPException, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import StreamingResponse

GOLD_URI = os.getenv("GOLD_URI", "s3://gold").rstrip("/")
METEO_BASE = os.getenv("METEO_BASE", f"{GOLD_URI}/r4-handoff-bf8449f-20261207/gold").rstrip("/")
OSM_BASE = os.getenv("OSM_BASE", f"{GOLD_URI}/r4-osm-r3-20261207/gold").rstrip("/")
ROAD_BASE = f"{OSM_BASE}/kpi_vigilance_road/r3road_20261207_01"

KPI_RUN = "f1d652375c584ee7ad2d0c4c1037cae9"
CUBE_RUN = "9f45f4341e7a41ff922299efcee8c8ac"
ML_RUN = "r37d7_20261207_full_01"
ROAD_RUN = "r3road_20261207_01"
OSM_SNAPSHOT = "777722012b9abff644530ad94ed1c8235153785a6e4804b2ffc0757dfe601518"
CACHE_SECONDS = int(os.getenv("CACHE_SECONDS", "600"))

TABLES = {
    "kpi": f"{METEO_BASE}/kpi_meteo_period",
    "cube": f"{METEO_BASE}/cube_meteo_monthly",
    "vigilance": f"{METEO_BASE}/fact_vigilance",
    "vigilance_manifest": f"{METEO_BASE}/fact_vigilance_manifest",
    "road_zone": f"{ROAD_BASE}/zone",
    "road_period": f"{ROAD_BASE}/period",
    "road_manifest": f"{ROAD_BASE}/manifest",
}
EXPECTED_ROWS = {"kpi": 28290, "cube": 2018, "vigilance": 131400, "vigilance_manifest": 1,
                 "road_zone": 5655, "road_period": 377, "road_manifest": 1}
ZONES_FILE = Path(os.getenv("ZONES_FILE", Path(__file__).parent / "zones.csv"))

app = FastAPI(title="MeteoRoute Morocco API", version="1.0")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["GET"], allow_headers=["*"])

_cache: dict[str, tuple[float, pd.DataFrame]] = {}


# ---------------------------------------------------------------- lecture
def storage_options():
    if not TABLES["kpi"].startswith("s3"):
        return None
    return {
        "AWS_ENDPOINT_URL": os.environ["S3_ENDPOINT"],
        "AWS_ACCESS_KEY_ID": os.environ["S3_ACCESS_KEY"],
        "AWS_SECRET_ACCESS_KEY": os.environ["S3_SECRET_KEY"],
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
    }


def load_table(name: str) -> pd.DataFrame:
    if name not in TABLES:
        raise ValueError(f"Table inconnue : {name}")
    hit = _cache.get(name)
    if hit and time.time() - hit[0] < CACHE_SECONDS:
        return hit[1]
    df = DeltaTable(TABLES[name], storage_options=storage_options()).to_pandas()
    _cache[name] = (time.time(), df)
    return df


def load_zones() -> pd.DataFrame:
    return pd.read_csv(ZONES_FILE)


def select_run(df, run_id):
    result = df[df["run_id"] == run_id].copy()
    if result.empty:
        raise ValueError(f"Run introuvable : {run_id}")
    return result


def validate_manifest(name, run_id):
    manifest = select_run(load_table(name), run_id)
    if len(manifest) != 1:
        raise ValueError("Manifeste non unique")
    if manifest.iloc[0]["status"] != "complete":
        raise ValueError("Publication non complète")
    return manifest


def load_kpis(period="day"):
    df = select_run(load_table("kpi"), KPI_RUN)
    return df[(df["period_type"] == period) & (df["source_model"] == "best_match")
              & (df["threshold_mm_per_hour"] == 10.0)].copy()


def load_cube(grouping_id=0):
    df = select_run(load_table("cube"), CUBE_RUN)
    return df[(df["grouping_id"] == grouping_id) & (df["source_model"] == "best_match")
              & (df["threshold_mm_per_hour"] == 10.0)].copy()


def load_vigilance():
    validate_manifest("vigilance_manifest", ML_RUN)
    df = select_run(load_table("vigilance"), ML_RUN)
    if len(df) != 131400:
        raise ValueError("Nombre de prédictions incorrect")
    if df["zone_id"].nunique() != 15:
        raise ValueError("Nombre de zones incorrect")
    if df.duplicated(["zone_id", "decision_time_utc"]).any():
        raise ValueError("Prédictions dupliquées")
    df["decision_time_utc"] = pd.to_datetime(df["decision_time_utc"], utc=True)
    return df


def load_road(level="zone", period="day"):
    validate_manifest("road_manifest", ROAD_RUN)
    df = select_run(load_table(f"road_{level}"), ROAD_RUN)
    return df[(df["period_type"] == period) & (df["snapshot_sha256"] == OSM_SNAPSHOT)
              & (df["buffer_radius_km"] == 10.0)].copy()


# ---------------------------------------------------------------- filtres et mise en forme
def parse_zones(zones: str | None):
    all_zones = load_zones()["zone_id"].tolist()
    if not zones:
        return all_zones
    chosen = [z for z in zones.split(",") if z in all_zones]
    if not chosen:
        raise HTTPException(400, "Sélectionnez au moins une zone.")
    return chosen


def filter_df(df, zones, start, end, column, by_zone=True):
    if by_zone and "zone_id" in df.columns:
        df = df[df["zone_id"].isin(zones)]
    dates = pd.to_datetime(df[column], utc=True)
    lo = pd.Timestamp(start, tz="UTC")
    hi = pd.Timestamp(end, tz="UTC") + pd.Timedelta(days=1)
    out = df[(dates >= lo) & (dates < hi)].copy()
    out[column] = pd.to_datetime(out[column], utc=True)
    return out


def clean(value):
    if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
        return None
    if hasattr(value, "item"):
        value = value.item()
        if isinstance(value, float) and (math.isnan(value) or math.isinf(value)):
            return None
    if isinstance(value, pd.Timestamp):
        return value.isoformat()
    return value


def records(df):
    out = []
    for row in df.to_dict(orient="records"):
        out.append({k: (v.strftime("%Y-%m-%d") if isinstance(v, pd.Timestamp) else clean(v)) for k, v in row.items()})
    return out


def ratio(a, b):
    return float(a) / float(b) if b else 0.0


def guard(fn):
    try:
        return fn()
    except HTTPException:
        raise
    except Exception as exc:  # erreurs de lecture ou de contrôle : message clair pour l'interface
        raise HTTPException(500, f"Erreur de traitement : {exc}")


DATE_2021, DATE_2025, DATE_END = "2021-01-01", "2025-01-01", "2025-12-31"


# ---------------------------------------------------------------- pages
@app.get("/api/health")
def health():
    return {"status": "ok"}


@app.get("/api/meta")
def meta():
    def build():
        z = load_zones()
        return {"zones": records(z[["zone_id", "zone_name", "latitude", "longitude", "region", "pilot"]]),
                "runs": {"kpi": KPI_RUN, "cube": CUBE_RUN, "ml": ML_RUN, "road": ROAD_RUN},
                "bounds": {"historical": [DATE_2021, DATE_END], "ml": [DATE_2025, DATE_END]}}
    return guard(build)


def _overview(zones, start, end):
    df = filter_df(load_kpis("day"), zones, start, end, "period_start")
    if df.empty:
        return {"empty": True}
    stats = df.groupby("zone_id", as_index=False).agg(intense_hours=("intense_hours", "sum"),
                                                      valid_precip_hours=("valid_precip_hours", "sum"),
                                                      max_gust_kmh=("max_gust_kmh", "max"),
                                                      precip_sum_mm=("precip_sum_mm", "sum"))
    stats["frequency_pct"] = stats["intense_hours"] / stats["valid_precip_hours"].replace(0, float("nan")) * 100
    geo = load_zones()[["zone_id", "zone_name", "latitude", "longitude"]].merge(stats, on="zone_id")
    return {"empty": False,
            "cards": {"zones": int(df["zone_id"].nunique()), "observed_hours": int(df["observed_hours"].sum()),
                      "intense_hours": int(df["intense_hours"].sum()), "max_gust_kmh": clean(df["max_gust_kmh"].max())},
            "zones": records(geo.sort_values("intense_hours", ascending=False))}


@app.get("/api/overview")
def overview(zones: str | None = None, start: str = DATE_2021, end: str = DATE_END):
    return guard(lambda: _overview(parse_zones(zones), start, end))


def meteo_frame(zones, start, end):
    return filter_df(load_kpis("day"), zones, start, end, "period_start")


@app.get("/api/meteo")
def meteo(zones: str | None = None, start: str = DATE_2021, end: str = DATE_END):
    def build():
        df = meteo_frame(parse_zones(zones), start, end)
        if df.empty:
            return {"empty": True}
        df["month"] = df["period_start"].dt.strftime("%Y-%m")
        monthly = df.groupby("month", as_index=False).agg(intense_hours=("intense_hours", "sum"),
                                                          max_gust_kmh=("max_gust_kmh", "max"),
                                                          precip_sum_mm=("precip_sum_mm", "sum"))
        rain = df.groupby("zone_id", as_index=False)["precip_sum_mm"].sum().sort_values("precip_sum_mm", ascending=False)
        return {"empty": False,
                "cards": {"episodes": int(df["intense_episodes_started"].sum()),
                          "frequency_pct": 100 * ratio(df["intense_hours"].sum(), df["valid_precip_hours"].sum()),
                          "max_gust_kmh": clean(df["max_gust_kmh"].max())},
                "monthly": records(monthly), "rain_by_zone": records(rain)}
    return guard(build)


def cube_frame(zones, start, end, classes=None):
    df = load_cube(0)
    df = df[df["zone_id"].isin(zones)].copy()
    df["period_start"] = pd.to_datetime(df["period_start"], utc=True)
    lo = pd.Timestamp(start, tz="UTC").replace(day=1)
    hi = pd.Timestamp(end, tz="UTC").replace(day=1)
    df = df[df["period_start"].between(lo, hi)].copy()
    all_classes = sorted(df["intensity_class"].dropna().unique().tolist())
    if classes:
        chosen = [c for c in classes.split(",") if c in all_classes]
        df = df[df["intensity_class"].isin(chosen)]
    return df, all_classes


@app.get("/api/cube")
def cube(zones: str | None = None, start: str = DATE_2021, end: str = DATE_END, classes: str | None = None):
    def build():
        df, all_classes = cube_frame(parse_zones(zones), start, end, classes)
        if df.empty:
            return {"empty": True, "classes": all_classes}
        summary = df.groupby(["zone_id", "intensity_class"], as_index=False)["observed_hours"].sum()
        pivot = summary.pivot_table(index="zone_id", columns="intensity_class", values="observed_hours",
                                    aggfunc="sum", fill_value=0).reset_index()
        return {"empty": False, "classes": all_classes, "pivot": records(pivot),
                "pivot_columns": [c for c in pivot.columns if c != "zone_id"]}
    return guard(build)


def vigilance_frame(zones, start, end):
    return filter_df(load_vigilance(), zones, start, end, "decision_time_utc")


@app.get("/api/vigilance")
def vigilance(zones: str | None = None, start: str = DATE_2025, end: str = DATE_END):
    def build():
        df = vigilance_frame(parse_zones(zones), start, end)
        if df.empty:
            return {"empty": True}
        alerts = int((df["predicted_class"] == 1).sum())
        df["day"] = df["decision_time_utc"].dt.floor("D")
        daily = df.groupby("day", as_index=False).agg(vigilance_hours=("predicted_class", "sum"),
                                                      mean_score=("positive_probability", "mean"))
        summary = df.groupby("zone_id", as_index=False).agg(vigilance_hours=("predicted_class", "sum"),
                                                            predictions=("predicted_class", "size"))
        summary["rate_pct"] = 100 * summary["vigilance_hours"] / summary["predictions"]
        trace = df[["algorithm", "model_id", "model_version", "dataset_version", "decision_threshold", "run_id"]].drop_duplicates()
        return {"empty": False,
                "cards": {"predictions": int(len(df)), "alerts": alerts, "rate_pct": 100 * alerts / len(df),
                          "threshold": clean(df["decision_threshold"].iloc[0])},
                "daily": records(daily), "by_zone": records(summary.sort_values("rate_pct", ascending=False)),
                "trace": records(trace)}
    return guard(build)


def roads_frame(zones, start, end):
    return filter_df(load_road("zone", "day"), zones, start, end, "period_start")


@app.get("/api/roads")
def roads(zones: str | None = None, start: str = DATE_2025, end: str = DATE_END):
    def build():
        df = roads_frame(parse_zones(zones), start, end)
        if df.empty:
            return {"empty": True}
        summary = df.groupby("zone_id", as_index=False).agg(exposed_segments=("exposed_segments", "max"),
                                                            vigilance_hours=("vigilance_hours", "sum"))
        national = filter_df(load_road("period", "day"), [], start, end, "period_start", by_zone=False)
        national = national.sort_values("period_start")[["period_start", "exposed_segments_distinct"]]
        return {"empty": False,
                "cards": {"zones": int(df["zone_id"].nunique()), "vigilance_hours": int(df["vigilance_hours"].sum()),
                          "max_exposed": int(df["exposed_segments"].max())},
                "by_zone": records(summary.sort_values("exposed_segments", ascending=False)),
                "national": records(national)}
    return guard(build)


@app.get("/api/quality")
def quality(zones: str | None = None, start: str = DATE_2021, end: str = DATE_END):
    def build():
        checks = []
        for name in TABLES:
            try:
                n = len(load_table(name))
                checks.append({"table": name, "rows": n, "expected": EXPECTED_ROWS[name],
                               "status": "OK" if n == EXPECTED_ROWS[name] else "À vérifier"})
            except Exception:
                checks.append({"table": name, "rows": 0, "expected": EXPECTED_ROWS[name], "status": "Erreur"})
        df = meteo_frame(parse_zones(zones), start, end)
        ml = validate_manifest("vigilance_manifest", ML_RUN)
        road = validate_manifest("road_manifest", ROAD_RUN)
        return {"checks": checks,
                "coverage": {"observations_pct": 100 * ratio(df["observed_hours"].sum(), df["expected_hours"].sum()),
                             "precip_pct": 100 * ratio(df["valid_precip_hours"].sum(), df["expected_hours"].sum())},
                "manifests": {"ml": records(ml)[0], "road": records(road)[0]},
                "provenance": TABLES}
    return guard(build)


# ---------------------------------------------------------------- export CSV
@app.get("/api/export/{name}.csv")
def export(name: str, zones: str | None = None, start: str | None = None, end: str | None = None,
           classes: str | None = None):
    def build():
        z = parse_zones(zones)
        if name == "meteorologie":
            df = meteo_frame(z, start or DATE_2021, end or DATE_END)
        elif name == "cube_analytique":
            df = cube_frame(z, start or DATE_2021, end or DATE_END, classes)[0]
        elif name == "vigilance_historique":
            df = vigilance_frame(z, start or DATE_2025, end or DATE_END)
        elif name == "exposition_routiere":
            df = roads_frame(z, start or DATE_2025, end or DATE_END)
        else:
            raise HTTPException(404, "Export inconnu")
        buf = io.StringIO()
        df.to_csv(buf, index=False)
        data = ("\ufeff" + buf.getvalue()).encode("utf-8")
        return StreamingResponse(io.BytesIO(data), media_type="text/csv",
                                 headers={"Content-Disposition": f'attachment; filename="{name}.csv"'})
    return guard(build)
