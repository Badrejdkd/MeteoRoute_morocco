import pandas as pd
import streamlit as st
import pydeck as pdk
import altair as alt

from data_loader import (
    TABLES,
    load_table,
    load_zones,
    load_kpis,
    load_cube,
    load_vigilance,
    load_road,
    validate_manifest,
    ML_RUN,
    ROAD_RUN,
)

# ==========================================
# 1. CONFIGURATION
# ==========================================

st.set_page_config(
    page_title="MeteoRoute Morocco",
    page_icon="🌦️",
    layout="wide",
    initial_sidebar_state="expanded",
)

st.markdown("""
<style>
.stApp {
    background-color: #f1f5f9;
    color: #0f172a;
}
[data-testid="stSidebar"] {
    background-color: #e2e8f0;
}
[data-testid="stMetric"] {
    background: white;
    padding: 22px;
    border-radius: 16px;
    border: 1px solid #dbeafe;
    box-shadow: 0 4px 15px rgba(15,23,42,.05);
}
.block-container {
    padding-top: 2rem;
}
.hero {
    background: linear-gradient(120deg,#0f172a,#075985,#0891b2);
    padding: 32px;
    border-radius: 20px;
    color: white;
    margin-bottom: 24px;
}
.hero h1 {
    color: white;
    margin: 0;
    font-size: 38px;
}
.hero p {
    color: #e0f2fe;
    margin-top: 10px;
}
</style>
""", unsafe_allow_html=True)


# ==========================================
# 2. FONCTIONS UTILITAIRES
# ==========================================

def number(value):
    return f"{value:,.0f}".replace(",", " ")


def ratio(numerator, denominator):
    return numerator / denominator if denominator else 0


def prepare_period(df):
    df = df.copy()
    df["period_start"] = pd.to_datetime(
        df["period_start"], utc=True
    )
    return df


def filter_zones(df):
    return df[df["zone_id"].isin(selected_zones)].copy()


def filter_period(df, column):
    dates = pd.to_datetime(df[column], utc=True)

    start = pd.Timestamp(start_date, tz="UTC")
    end = pd.Timestamp(end_date, tz="UTC") + pd.Timedelta(days=1)

    return df[(dates >= start) & (dates < end)].copy()


def show_line(df, x, y, title, color="#0891b2"):
    if df.empty:
        st.info("Aucune donnée pour cette sélection.")
        return

    chart = alt.Chart(df).mark_line(
        point=True,
        color=color,
    ).encode(
        x=alt.X(f"{x}:T", title="Période"),
        y=alt.Y(f"{y}:Q", title=title),
        tooltip=[x, y],
    ).properties(height=320).interactive()

    st.altair_chart(chart, use_container_width=True)


def show_bar(df, x, y, title):
    if df.empty:
        st.info("Aucune donnée disponible.")
        return

    chart = alt.Chart(df).mark_bar(
        cornerRadiusTopLeft=5,
        cornerRadiusTopRight=5,
        color="#0891b2",
    ).encode(
        x=alt.X(f"{x}:N", sort="-y", title="Zone"),
        y=alt.Y(f"{y}:Q", title=title),
        tooltip=[x, y],
    ).properties(height=340)

    st.altair_chart(chart, use_container_width=True)


def download(df, filename):
    st.download_button(
        "Télécharger les données CSV",
        df.to_csv(index=False).encode("utf-8-sig"),
        file_name=filename,
        mime="text/csv",
    )


# ==========================================
# 3. NAVIGATION
# ==========================================

try:
    zones = load_zones()
except Exception as exc:
    st.error(f"Référentiel inaccessible : {exc}")
    st.stop()

st.sidebar.title("🌦️ MeteoRoute")
st.sidebar.caption("MOROCCO · BIG DATA PLATFORM")

page = st.sidebar.radio(
    "Navigation",
    [
        "🏠 Vue générale",
        "🌧️ Météorologie",
        "📊 Cube analytique",
        "🧠 Vigilance ML",
        "🛣️ Exposition routière",
        "🛡️ Qualité des données",
    ],
)

st.sidebar.divider()

zone_names = dict(zip(zones["zone_id"], zones["zone_name"]))

selected_zones = st.sidebar.multiselect(
    "Zones météorologiques",
    zones["zone_id"].tolist(),
    default=zones["zone_id"].tolist(),
    format_func=lambda z: zone_names.get(z, z),
)

historical_ml = page in [
    "🧠 Vigilance ML",
    "🛣️ Exposition routière",
]

min_date = pd.Timestamp(
    "2025-01-01" if historical_ml else "2021-01-01"
).date()

max_date = pd.Timestamp("2025-12-31").date()

date_range = st.sidebar.date_input(
    "Période historique",
    value=(min_date, max_date),
    min_value=min_date,
    max_value=max_date,
    key=f"dates_{historical_ml}",
)

if len(date_range) != 2:
    st.warning("Sélectionnez deux dates.")
    st.stop()

start_date, end_date = date_range

if not selected_zones:
    st.warning("Sélectionnez au moins une zone.")
    st.stop()

st.sidebar.divider()
st.sidebar.caption("Architecture Lambda")
st.sidebar.caption("MinIO · Delta Lake · Spark · Airflow")
st.sidebar.caption("R4 — Sofia Hazime")

st.markdown("""
<div class="hero">
    <h1>🌦️ MeteoRoute Morocco</h1>
    <p>Plateforme Big Data d'analyse météorologique
    et de vigilance routière</p>
</div>
""", unsafe_allow_html=True)

st.caption(
    "Données historiques et simulation rétrospective. "
    "Ce système ne fournit pas d'alertes opérationnelles en temps réel."
)


# ==========================================
# 4. VUE GENERALE
# ==========================================

def overview():
    df = prepare_period(load_kpis("day"))
    df = filter_period(filter_zones(df), "period_start")

    if df.empty:
        st.info("Aucune donnée disponible.")
        return

    st.header("Vue générale")

    a, b, c, d = st.columns(4)

    a.metric("Zones analysées", df["zone_id"].nunique())
    b.metric("Heures-zone observées", number(df["observed_hours"].sum()))
    c.metric("Heures-zone intenses", number(df["intense_hours"].sum()))
    d.metric("Rafale maximale", f"{df['max_gust_kmh'].max():.1f} km/h")

    st.subheader("Cartographie météorologique")

    stats = df.groupby("zone_id", as_index=False).agg(
        intense_hours=("intense_hours", "sum"),
        valid_precip_hours=("valid_precip_hours", "sum"),
        max_gust_kmh=("max_gust_kmh", "max"),
    )

    stats["frequency_pct"] = (
        stats["intense_hours"]
        / stats["valid_precip_hours"].replace(0, float("nan"))
        * 100
    )

    geo = zones.merge(stats, on="zone_id")
    geo = geo.dropna(subset=["frequency_pct"])

    geo["radius"] = 12000 + geo["frequency_pct"] * 3000

    geo["color"] = geo["frequency_pct"].apply(
        lambda x: [239, 68, 68, 190] if x >= 5
        else [245, 158, 11, 190] if x >= 1
        else [14, 165, 233, 190]
    )

    if not geo.empty:
        layer = pdk.Layer(
            "ScatterplotLayer",
            data=geo,
            get_position="[longitude, latitude]",
            get_radius="radius",
            get_fill_color="color",
            pickable=True,
        )

        st.pydeck_chart(
            pdk.Deck(
                layers=[layer],
                initial_view_state=pdk.ViewState(
                    latitude=float(geo["latitude"].mean()),
                    longitude=float(geo["longitude"].mean()),
                    zoom=4.5,
                    pitch=0,
                ),
                tooltip={
                    "html": "<b>{zone_name}</b><br/>"
                            "Heures intenses : {intense_hours}<br/>"
                            "Rafale maximale : {max_gust_kmh} km/h"
                },
            )
        )

        st.caption(
            "Couleurs descriptives selon la fréquence historique "
            "des précipitations intenses : bleu < 1 %, "
            "orange de 1 à moins de 5 %, rouge ≥ 5 %. "
            "Ces seuils visuels ne sont pas des niveaux d'alerte officiels."
        )

    st.subheader("Comparaison des zones")

    show_bar(
        stats,
        "zone_id",
        "intense_hours",
        "Heures de précipitations intenses",
    )


# ==========================================
# 5. METEOROLOGIE
# ==========================================

def meteorology():
    st.header("Analyse météorologique")

    df = prepare_period(load_kpis("day"))
    df = filter_period(filter_zones(df), "period_start")

    if df.empty:
        st.info("Aucune donnée disponible.")
        return

    a, b, c = st.columns(3)

    a.metric(
        "Épisodes intenses démarrés",
        number(df["intense_episodes_started"].sum()),
    )

    b.metric(
        "Fréquence des heures intenses",
        f"{100 * ratio(df['intense_hours'].sum(), df['valid_precip_hours'].sum()):.2f} %",
    )

    c.metric(
        "Rafale maximale",
        f"{df['max_gust_kmh'].max():.1f} km/h",
    )

    df["month"] = df["period_start"].dt.strftime("%Y-%m")

    monthly = df.groupby("month", as_index=False).agg(
        intense_hours=("intense_hours", "sum"),
        max_gust_kmh=("max_gust_kmh", "max"),
        precip_sum_mm=("precip_sum_mm", "sum"),
    )

    monthly["month"] = pd.to_datetime(monthly["month"])

    st.subheader("Évolution des précipitations intenses")

    show_line(
        monthly, "month", "intense_hours",
        "Heures-zone intenses"
    )

    st.subheader("Évolution des rafales maximales")

    show_line(
        monthly, "month", "max_gust_kmh",
        "Rafale maximale (km/h)", "#f59e0b"
    )

    st.subheader("Précipitations cumulées par zone")

    rain = df.groupby("zone_id", as_index=False)[
        "precip_sum_mm"
    ].sum()

    show_bar(rain, "zone_id", "precip_sum_mm", "Cumul (mm)")

    with st.expander("Données détaillées"):
        st.dataframe(df, use_container_width=True)

    download(df, "meteorologie.csv")


# ==========================================
# 6. CUBE ANALYTIQUE
# ==========================================

def cube_analysis():
    st.header("Analyse multidimensionnelle")

    st.info(
        "Cube OLAP mensuel : dimensions période, zone "
        "et classe d'intensité. Seul grouping_id = 0 "
        "est utilisé afin d'éviter le double comptage."
    )

    df = prepare_period(load_cube(0))
    df = filter_zones(df)

    start_month = pd.Timestamp(start_date, tz="UTC").replace(day=1)
    end_month = pd.Timestamp(end_date, tz="UTC").replace(day=1)

    df = df[
        df["period_start"].between(start_month, end_month)
    ].copy()

    st.caption(
        "Les mois sélectionnés sont considérés dans leur intégralité."
    )

    if df.empty:
        st.info("Aucune donnée disponible.")
        return

    classes = df["intensity_class"].dropna().unique().tolist()

    chosen = st.multiselect(
        "Classes d'intensité",
        classes,
        default=classes,
    )

    df = df[df["intensity_class"].isin(chosen)]

    summary = df.groupby(
        ["zone_id", "intensity_class"],
        as_index=False,
    )["observed_hours"].sum()

    chart = alt.Chart(summary).mark_bar().encode(
        x=alt.X("zone_id:N", title="Zone"),
        y=alt.Y("observed_hours:Q", title="Heures observées"),
        color="intensity_class:N",
        tooltip=["zone_id", "intensity_class", "observed_hours"],
    ).properties(height=380)

    st.altair_chart(chart, use_container_width=True)

    pivot = df.pivot_table(
        index="zone_id",
        columns="intensity_class",
        values="observed_hours",
        aggfunc="sum",
        fill_value=0,
    )

    st.subheader("Tableau croisé dynamique")
    st.dataframe(pivot, use_container_width=True)

    download(df, "cube_analytique.csv")


# ==========================================
# 7. VIGILANCE MACHINE LEARNING
# ==========================================

def vigilance():
    st.header("Vigilance intelligente")

    st.warning(
        "Simulation historique 2025. Les probabilités du modèle "
        "sont des scores non calibrés et ne représentent pas "
        "une probabilité réelle d'accident routier."
    )

    df = load_vigilance()
    df = filter_period(
        filter_zones(df),
        "decision_time_utc",
    )

    if df.empty:
        st.info("Aucune prédiction disponible.")
        return

    alerts = df[df["predicted_class"] == 1]

    a, b, c, d = st.columns(4)

    a.metric("Prédictions", number(len(df)))
    b.metric("Heures-zone en vigilance", number(len(alerts)))
    c.metric("Taux de vigilance", f"{100 * len(alerts) / len(df):.2f} %")
    d.metric("Seuil de décision", f"{df['decision_threshold'].iloc[0]:.2f}")

    st.subheader("Évolution de la vigilance")

    df["day"] = df["decision_time_utc"].dt.floor("D")

    daily = df.groupby("day", as_index=False).agg(
        vigilance_hours=("predicted_class", "sum"),
        mean_score=("positive_probability", "mean"),
    )

    show_line(
        daily, "day", "vigilance_hours",
        "Heures-zone en vigilance", "#ef4444"
    )

    st.subheader("Score moyen du modèle")

    show_line(
        daily, "day", "mean_score",
        "Score moyen non calibré"
    )

    st.subheader("Comparaison par zone")

    summary = df.groupby("zone_id", as_index=False).agg(
        vigilance_hours=("predicted_class", "sum"),
        predictions=("predicted_class", "size"),
    )

    summary["rate_pct"] = (
        100 * summary["vigilance_hours"]
        / summary["predictions"]
    )

    show_bar(
        summary, "zone_id", "rate_pct",
        "Taux de vigilance (%)"
    )

    st.subheader("Traçabilité du modèle")

    st.dataframe(
        df[[
            "algorithm",
            "model_id",
            "model_version",
            "dataset_version",
            "decision_threshold",
            "run_id",
        ]].drop_duplicates(),
        use_container_width=True,
    )

    download(df, "vigilance_historique.csv")


# ==========================================
# 8. EXPOSITION ROUTIERE
# ==========================================

def roads():
    st.header("Exposition routière")

    st.info(
        "Analyse spatiale avec un rayon de 10 km autour "
        "des zones météo. Réseau OSM du 30 novembre 2026 "
        "appliqué rétrospectivement à 2025."
    )

    df = prepare_period(load_road("zone", "day"))
    df = filter_period(filter_zones(df), "period_start")

    if df.empty:
        st.info("Aucune donnée routière disponible.")
        return

    a, b, c = st.columns(3)

    a.metric("Zones couvertes", df["zone_id"].nunique())
    b.metric(
        "Heures-zone en vigilance",
        number(df["vigilance_hours"].sum()),
    )
    c.metric(
        "Maximum exposé par zone-jour",
        number(df["exposed_segments"].max()),
    )

    st.subheader("Exposition maximale par zone")

    summary = df.groupby("zone_id", as_index=False).agg(
        exposed_segments=("exposed_segments", "max"),
        vigilance_hours=("vigilance_hours", "sum"),
    )

    show_bar(
        summary, "zone_id", "exposed_segments",
        "Maximum de segments exposés sur une journée"
    )

    st.subheader("Exposition nationale dédupliquée")

    national = prepare_period(load_road("period", "day"))
    national = filter_period(national, "period_start")

    st.caption(
        "Cette série nationale couvre toutes les zones, "
        "indépendamment du filtre géographique."
    )

    show_line(
        national,
        "period_start",
        "exposed_segments_distinct",
        "Segments distincts exposés",
        "#f97316",
    )

    st.caption(
        "Les segments ne sont pas additionnés entre les zones "
        "ou entre les jours, afin d'éviter les doubles comptages."
    )

    st.dataframe(summary, use_container_width=True)

    download(df, "exposition_routiere.csv")

    st.caption(
        "© OpenStreetMap contributors — ODbL. "
        "Source : Geofabrik. L'exposition calculée ne constitue "
        "ni une fermeture de route ni une preuve de danger réel."
    )


# ==========================================
# 9. QUALITE DES DONNEES
# ==========================================

def quality():
    st.header("Qualité et gouvernance des données")

    expected = {
        "kpi": 28290,
        "cube": 2018,
        "vigilance": 131400,
        "vigilance_manifest": 1,
        "road_zone": 5655,
        "road_period": 377,
        "road_manifest": 1,
    }

    results = []

    for name in TABLES:
        try:
            df = load_table(name)

            results.append({
                "Table": name,
                "Lignes": len(df),
                "Attendu": expected[name],
                "Statut": (
                    "OK" if len(df) == expected[name]
                    else "À vérifier"
                ),
            })

        except Exception:
            results.append({
                "Table": name,
                "Lignes": 0,
                "Attendu": expected[name],
                "Statut": "Erreur",
            })

    checks = pd.DataFrame(results)

    st.metric(
        "Tables avec volume conforme",
        f"{(checks['Statut'] == 'OK').sum()} / {len(checks)}",
    )

    st.dataframe(checks, use_container_width=True)

    df = prepare_period(load_kpis("day"))
    df = filter_period(filter_zones(df), "period_start")

    a, b = st.columns(2)

    a.metric(
        "Couverture des observations",
        f"{100 * ratio(df['observed_hours'].sum(), df['expected_hours'].sum()):.2f} %",
    )

    b.metric(
        "Couverture des précipitations",
        f"{100 * ratio(df['valid_precip_hours'].sum(), df['expected_hours'].sum()):.2f} %",
    )

    st.subheader("Manifestes de publication")

    ml_manifest = validate_manifest("vigilance_manifest", ML_RUN)
    road_manifest = validate_manifest("road_manifest", ROAD_RUN)

    st.success("Les deux manifestes sont complets.")

    with st.expander("Manifeste Machine Learning"):
        st.dataframe(ml_manifest)

    with st.expander("Manifeste routier"):
        st.dataframe(road_manifest)

    with st.expander("Provenance des tables Delta Lake"):
        st.json(TABLES)


# ==========================================
# 10. EXECUTION
# ==========================================

pages = {
    "🏠 Vue générale": overview,
    "🌧️ Météorologie": meteorology,
    "📊 Cube analytique": cube_analysis,
    "🧠 Vigilance ML": vigilance,
    "🛣️ Exposition routière": roads,
    "🛡️ Qualité des données": quality,
}

try:
    with st.spinner("Chargement des données Delta Lake..."):
        pages[page]()

except Exception as exc:
    st.error(f"Erreur de traitement : {exc}")

st.divider()

st.caption(
    "MeteoRoute Morocco | Projet Big Data | EMSI "
    "| R4 — Orchestration, visualisation et monitoring"
)
