
import os
import pandas as pd
import streamlit as st
from deltalake import DeltaTable
from pathlib import Path


GOLD_URI = os.getenv("GOLD_URI", "s3://gold").rstrip("/")

METEO_BASE = f"{GOLD_URI}/r4-handoff-bf8449f-20261207/gold"
OSM_BASE = f"{GOLD_URI}/r4-osm-r3-20261207/gold"

ROAD_BASE = f"{OSM_BASE}/kpi_vigilance_road/r3road_20261207_01"

KPI_RUN = "f1d652375c584ee7ad2d0c4c1037cae9"
CUBE_RUN = "9f45f4341e7a41ff922299efcee8c8ac"
ML_RUN = "r37d7_20261207_full_01"
ROAD_RUN = "r3road_20261207_01"

OSM_SNAPSHOT = (
    "777722012b9abff644530ad94ed1c823"
    "5153785a6e4804b2ffc0757dfe601518"
)

TABLES = {
    "kpi": f"{METEO_BASE}/kpi_meteo_period",
    "cube": f"{METEO_BASE}/cube_meteo_monthly",
    "vigilance": f"{METEO_BASE}/fact_vigilance",
    "vigilance_manifest": f"{METEO_BASE}/fact_vigilance_manifest",
    "road_zone": f"{ROAD_BASE}/zone",
    "road_period": f"{ROAD_BASE}/period",
    "road_manifest": f"{ROAD_BASE}/manifest",
}


def storage_options():
    return {
        "AWS_ENDPOINT_URL": os.environ["S3_ENDPOINT"],
        "AWS_ACCESS_KEY_ID": os.environ["S3_ACCESS_KEY"],
        "AWS_SECRET_ACCESS_KEY": os.environ["S3_SECRET_KEY"],
        "AWS_REGION": "us-east-1",
        "AWS_ALLOW_HTTP": "true",
        "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
    }


@st.cache_data(ttl=600, show_spinner=False)
def load_table(name):
    if name not in TABLES:
        raise ValueError(f"Table inconnue : {name}")

    table = DeltaTable(
        TABLES[name],
        storage_options=storage_options(),
    )

    return table.to_pandas()


@st.cache_data(ttl=600, show_spinner=False)
def load_zones():
    path = Path(__file__).parent / "zones.csv"
    return pd.read_csv(path)


def select_run(df, run_id):
    result = df[df["run_id"] == run_id].copy()

    if result.empty:
        raise ValueError(f"Run introuvable : {run_id}")

    return result


def load_kpis(period="month"):
    df = select_run(load_table("kpi"), KPI_RUN)

    return df[
        (df["period_type"] == period)
        & (df["source_model"] == "best_match")
        & (df["threshold_mm_per_hour"] == 10.0)
    ].copy()


def load_cube(grouping_id=0):
    df = select_run(load_table("cube"), CUBE_RUN)

    return df[
        (df["grouping_id"] == grouping_id)
        & (df["source_model"] == "best_match")
        & (df["threshold_mm_per_hour"] == 10.0)
    ].copy()


def validate_manifest(name, run_id):
    manifest = select_run(load_table(name), run_id)

    if len(manifest) != 1:
        raise ValueError("Manifeste non unique")

    if manifest.iloc[0]["status"] != "complete":
        raise ValueError("Publication non complete")

    return manifest


def load_vigilance():
    validate_manifest("vigilance_manifest", ML_RUN)

    df = select_run(load_table("vigilance"), ML_RUN)

    if len(df) != 131400:
        raise ValueError("Nombre de predictions incorrect")

    if df["zone_id"].nunique() != 15:
        raise ValueError("Nombre de zones incorrect")

    if df.duplicated(["zone_id", "decision_time_utc"]).any():
        raise ValueError("Predictions dupliquees")

    df["decision_time_utc"] = pd.to_datetime(
        df["decision_time_utc"], utc=True
    )

    return df


def load_road(level="zone", period="day"):
    if level not in ("zone", "period"):
        raise ValueError("Niveau routier inconnu")

    validate_manifest("road_manifest", ROAD_RUN)

    df = select_run(load_table(f"road_{level}"), ROAD_RUN)

    return df[
        (df["period_type"] == period)
        & (df["snapshot_sha256"] == OSM_SNAPSHOT)
        & (df["buffer_radius_km"] == 10.0)
    ].copy()
