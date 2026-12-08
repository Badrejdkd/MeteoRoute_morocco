"""KPI historiques météo et exposition routière potentielle par période UTC."""
import argparse
import math
from datetime import datetime, timezone
from uuid import uuid4

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.settings import DEFAULT_MODEL
from common.spark_session import get_spark
from analytics.build_facts import FACT_TABLE, ZONE_TABLE, DATE_TABLE
from analytics.gold_utils import set_utc, validate_keys

KPI_TABLE = "s3a://gold/kpi_meteo_period"
ROAD_TABLE = "s3a://gold/kpi_road_exposure"
BRIDGE_TABLE = "s3a://gold/bridge_zone_road"
DEFAULT_THRESHOLD_MM = 10.0  # Paramètre d'étude, pas un seuil officiel.


def check_threshold(value):
    value = float(value)
    if not math.isfinite(value) or value <= 0:
        raise ValueError("Le seuil doit être fini et strictement positif")
    return value


def select_forecast_as_of(fact, decision_time, source_model=DEFAULT_MODEL):
    """Sélectionner une révision disponible par heure future, sans l'agréger avec l'historique."""
    if not isinstance(decision_time, datetime) or decision_time.utcoffset() is None:
        raise ValueError("decision_time doit comporter un fuseau horaire")
    if not source_model or not source_model.strip():
        raise ValueError("source_model est obligatoire")
    set_utc(fact.sparkSession)
    cutoff = F.lit(decision_time.astimezone(timezone.utc))
    eligible = fact.filter((F.col("data_type") == "forecast") &
                           (F.col("source_model") == source_model) &
                           (F.col("observation_type") == "hourly") &
                           (F.col("temporal_type") == "future_forecast") &
                           (F.col("fetched_at_utc") <= cutoff) &
                           (F.col("valid_time_utc") > cutoff))
    keys = ["zone_id", "valid_time_utc", "data_type", "source_model", "fetched_at_utc", "observation_type"]
    validate_keys(eligible, keys)
    window = Window.partitionBy("zone_id", "valid_time_utc", "source_model", "observation_type").orderBy(
        F.col("fetched_at_utc").desc())
    return eligible.withColumn("_revision_rank", F.row_number().over(window)).filter(
        F.col("_revision_rank") == 1).drop("_revision_rank")


def prepare_historical(fact, source_model=DEFAULT_MODEL, threshold_mm=DEFAULT_THRESHOLD_MM):
    """Un modèle historique ; une observation au plus par zone et heure UTC."""
    threshold_mm = check_threshold(threshold_mm)
    if not source_model or not source_model.strip():
        raise ValueError("source_model est obligatoire")
    set_utc(fact.sparkSession)
    historical = fact.filter((F.col("data_type") == "historical") &
                             (F.col("source_model") == source_model))
    validate_keys(historical, ["zone_id", "valid_time_utc"])
    invalid_time = ((F.col("valid_time_utc") != F.date_trunc("hour", F.col("valid_time_utc"))) |
                    ~F.col("date_key").eqNullSafe(F.to_date("valid_time_utc")))
    if historical.filter(invalid_time).limit(1).count():
        raise ValueError("Heure ou date UTC incohérente")
    quality_ok = F.coalesce(F.col("quality_status") == "valid", F.lit(False))
    def usable(name):
        c = F.col(name)
        return F.coalesce(quality_ok & c.isNotNull() & ~F.isnan(c) & (c >= 0) &
                          (c != float("inf")), F.lit(False))
    result = (historical.withColumn("precip_valid", usable("precipitation_mm"))
              .withColumn("gust_valid", usable("wind_gusts_kmh"))
              .withColumn("quality_valid", quality_ok)
              .withColumn("intense", F.col("precip_valid") &
                          (F.col("precipitation_mm") >= F.lit(threshold_mm))))
    window = Window.partitionBy("zone_id").orderBy("valid_time_utc")
    result = (result.withColumn("_previous_time", F.lag("valid_time_utc").over(window))
              .withColumn("_previous_intense", F.lag("intense").over(window)))
    consecutive = ((F.col("valid_time_utc").cast("long") - F.col("_previous_time").cast("long")) == 3600)
    return (result.withColumn("episode_start", F.col("intense") &
                             ~F.coalesce(consecutive & F.col("_previous_intense"), F.lit(False)))
            .withColumn("intensity_class", F.when(~F.col("precip_valid"), "unknown")
                        .when(F.col("intense"), "intense").otherwise("below_threshold"))
            .withColumn("threshold_mm_per_hour", F.lit(threshold_mm))
            .drop("_previous_time", "_previous_intense"))


def check_dimensions(prepared, zones, dates):
    validate_keys(zones, ["zone_id"])
    validate_keys(dates, ["date_key"])
    if prepared.join(zones.select("zone_id"), "zone_id", "left_anti").limit(1).count():
        raise ValueError("Zone absente de dim_zone")
    if prepared.join(dates.select("date_key"), "date_key", "left_anti").limit(1).count():
        raise ValueError("Date absente de dim_date")


def period_rows(prepared):
    daily = prepared.withColumn("period_type", F.lit("day")).withColumn("period_start", F.col("date_key"))
    monthly = prepared.withColumn("period_type", F.lit("month")).withColumn("period_start", F.trunc("date_key", "month"))
    return daily.unionByName(monthly)


def build_kpis(prepared):
    df = period_rows(prepared)
    grouped = df.groupBy("period_type", "period_start", "zone_id", "source_model", "threshold_mm_per_hour").agg(
        F.count("*").alias("observed_hours"),
        F.sum(F.when(F.col("quality_valid"), 1).otherwise(0)).alias("quality_valid_hours"),
        F.sum(F.when(F.col("precip_valid"), 1).otherwise(0)).alias("valid_precip_hours"),
        F.sum(F.when(F.col("gust_valid"), 1).otherwise(0)).alias("valid_gust_hours"),
        F.sum(F.when(F.col("intense"), 1).otherwise(0)).alias("intense_hours"),
        F.sum(F.when(F.col("episode_start"), 1).otherwise(0)).alias("intense_episodes_started"),
        F.max(F.when(F.col("gust_valid"), F.col("wind_gusts_kmh"))).alias("max_gust_kmh"),
        F.sum(F.when(F.col("precip_valid"), F.col("precipitation_mm"))).alias("precip_sum_mm"),
        F.countDistinct(F.when(F.col("intense"), F.col("zone_id"))).alias("concerned_zones"),
    )
    expected = F.when(F.col("period_type") == "day", F.lit(24)).otherwise(F.dayofmonth(F.last_day("period_start")) * 24)
    return (grouped.withColumn("expected_hours", expected.cast("long"))
            .withColumn("observation_coverage", F.col("observed_hours") / F.col("expected_hours"))
            .withColumn("precip_coverage", F.col("valid_precip_hours") / F.col("expected_hours"))
            .withColumn("intense_frequency", F.when(F.col("valid_precip_hours") > 0,
                                                   F.col("intense_hours") / F.col("valid_precip_hours")))
            .withColumn("episodes_per_24_valid_hours", F.when(F.col("valid_precip_hours") > 0,
                        F.col("intense_episodes_started") * 24.0 / F.col("valid_precip_hours"))))


def build_road_exposure(prepared, bridge, snapshot_sha256, radius_km):
    """Compter les identifiants distincts dans un snapshot/rayon, jamais les longueurs."""
    if not snapshot_sha256 or not math.isfinite(radius_km) or radius_km <= 0:
        raise ValueError("Snapshot et rayon positifs obligatoires")
    selected = bridge.filter((F.col("snapshot_sha256") == snapshot_sha256) &
                             (F.col("buffer_radius_km") == radius_km))
    validate_keys(selected, ["zone_id", "road_segment_id", "snapshot_sha256", "buffer_radius_km"])
    if not selected.limit(1).count():
        raise ValueError("Aucune association pour ce snapshot et rayon")
    if selected.filter(~F.coalesce(F.col("quality_status") == "valid", F.lit(False))).limit(1).count():
        raise ValueError("Association spatiale de qualité invalide")
    zone_periods = (period_rows(prepared).filter(F.col("intense"))
                    .select("period_type", "period_start", "zone_id", "source_model", "threshold_mm_per_hour").distinct())
    return (zone_periods.join(selected.select("zone_id", "road_segment_id"), "zone_id")
            .groupBy("period_type", "period_start", "source_model", "threshold_mm_per_hour")
            .agg(F.countDistinct("road_segment_id").alias("exposed_segment_count"),
                 F.countDistinct("zone_id").alias("linked_concerned_zones"))
            .withColumn("snapshot_sha256", F.lit(snapshot_sha256))
            .withColumn("buffer_radius_km", F.lit(float(radius_km))))


def publish_snapshot(df, table, run_id, job):
    """Un run immuable par publication ; l'historique des exécutions reste conservé."""
    (df.withColumn("run_id", F.lit(run_id)).withColumn("gold_ingested_at_utc", F.current_timestamp())
     .withColumn("gold_job", F.lit(job)).write.format("delta").mode("append").save(table))


def run(spark, fact_table=FACT_TABLE, zone_table=ZONE_TABLE, date_table=DATE_TABLE,
        kpi_table=KPI_TABLE, model=DEFAULT_MODEL, threshold_mm=DEFAULT_THRESHOLD_MM,
        bridge_table=None, snapshot_sha256=None, radius_km=None, road_table=ROAD_TABLE):
    set_utc(spark)
    if any(value is not None for value in (bridge_table, snapshot_sha256, radius_km)) and (
        not bridge_table or not snapshot_sha256 or radius_km is None
    ):
        raise ValueError("Fournir ensemble --bridge-table, --snapshot-sha256 et --radius-km")
    prepared = prepare_historical(spark.read.format("delta").load(fact_table), model, threshold_mm)
    if not prepared.limit(1).count():
        raise ValueError("Aucune donnée historique pour ce modèle")
    check_dimensions(prepared, spark.read.format("delta").load(zone_table), spark.read.format("delta").load(date_table))
    kpis = build_kpis(prepared)
    roads = (build_road_exposure(prepared, spark.read.format("delta").load(bridge_table),
                                 snapshot_sha256, radius_km) if bridge_table else None)
    run_id = uuid4().hex
    print(f"run_id={run_id}", flush=True)
    publish_snapshot(kpis, kpi_table, run_id, "build_kpis")
    if roads is not None:
        publish_snapshot(roads, road_table, run_id, "build_kpis")
    print(f"publication terminée : {run_id}", flush=True)
    return run_id


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--fact-table", default=FACT_TABLE)
    p.add_argument("--zone-table", default=ZONE_TABLE)
    p.add_argument("--date-table", default=DATE_TABLE)
    p.add_argument("--kpi-table", default=KPI_TABLE)
    p.add_argument("--model", default=DEFAULT_MODEL)
    p.add_argument("--threshold-mm", type=float, default=DEFAULT_THRESHOLD_MM)
    p.add_argument("--bridge-table", default=None, help=f"Activer l'exposition, p. ex. {BRIDGE_TABLE}")
    p.add_argument("--snapshot-sha256")
    p.add_argument("--radius-km", type=float)
    p.add_argument("--road-table", default=ROAD_TABLE)
    a = p.parse_args()
    spark = get_spark("build_kpis")
    try:
        run(spark, a.fact_table, a.zone_table, a.date_table, a.kpi_table, a.model, a.threshold_mm,
            a.bridge_table, a.snapshot_sha256, a.radius_km, a.road_table)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
