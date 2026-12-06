"""Labels météo à horizon de trois heures sur un historique horaire UTC."""
import math

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.settings import DEFAULT_MODEL
from analytics.gold_utils import set_utc, validate_keys

WEATHER_COLUMNS = ("temperature_c", "relative_humidity_pct", "precipitation_mm",
                   "wind_speed_kmh", "wind_gusts_kmh")
DEFAULT_PRECIP_THRESHOLD = 10.0
HORIZON_HOURS = 3


def _threshold(value, name):
    if value is None or not math.isfinite(float(value)) or float(value) <= 0:
        raise ValueError(f"{name} doit être un nombre fini strictement positif")
    return float(value)


def prepare_history(fact, source_model=DEFAULT_MODEL):
    """Un seul modèle historique ; les mesures non admissibles deviennent NULL."""
    if not source_model or not source_model.strip():
        raise ValueError("Un modèle source est obligatoire")
    set_utc(fact.sparkSession)
    df = fact.filter((F.col("data_type") == "historical") & (F.col("source_model") == source_model))
    validate_keys(df, ["zone_id", "valid_time_utc"])
    invalid_key = ((F.length(F.trim(F.col("zone_id"))) == 0) |
                   (F.col("valid_time_utc") != F.date_trunc("hour", F.col("valid_time_utc"))))
    if df.filter(invalid_key).limit(1).count():
        raise ValueError("Zone vide ou horodatage non horaire")
    quality = F.coalesce(F.col("quality_status") == "valid", F.lit(False))
    for name in WEATHER_COLUMNS:
        value = F.col(name).cast("double")
        valid = quality & value.isNotNull() & ~F.isnan(value) & (F.abs(value) != float("inf"))
        if name == "relative_humidity_pct":
            valid = valid & value.between(0, 100)
        elif name in ("precipitation_mm", "wind_speed_kmh", "wind_gusts_kmh"):
            valid = valid & (value >= 0)
        df = df.withColumn(name, F.when(valid, value).otherwise(F.lit(None).cast("double")))
    return df


def build_labels(history, gust_threshold_kmh, precip_threshold_mm=DEFAULT_PRECIP_THRESHOLD):
    """1 si événement confirmé ; 0 si 3 heures complètes sans événement ; NULL sinon."""
    set_utc(history.sparkSession)
    rain = _threshold(precip_threshold_mm, "precip_threshold_mm")
    gust = _threshold(gust_threshold_kmh, "gust_threshold_kmh")
    future = (Window.partitionBy("zone_id").orderBy(F.col("valid_time_utc").cast("long"))
              .rangeBetween(3600, HORIZON_HOURS * 3600))
    precip = F.col("precipitation_mm")
    wind = F.col("wind_gusts_kmh")
    triggered = F.coalesce((precip >= rain) | (wind >= gust), F.lit(False))
    complete = precip.isNotNull() & wind.isNotNull()
    df = (history.withColumn("_future_positive", F.max(F.when(triggered, 1).otherwise(0)).over(future))
          .withColumn("future_complete_hours", F.count(F.when(complete, F.lit(1))).over(future)))
    return (df.withColumn("label", F.when(F.col("_future_positive") == 1, F.lit(1))
                          .when(F.col("future_complete_hours") == HORIZON_HOURS, F.lit(0))
                          .otherwise(F.lit(None).cast("int")))
            .withColumn("label_horizon_end_utc", F.col("valid_time_utc") + F.expr("INTERVAL 3 HOURS"))
            .withColumn("precip_threshold_mm", F.lit(rain))
            .withColumn("gust_threshold_kmh", F.lit(gust))
            .drop("_future_positive"))


def label_summary(labeled):
    """Une ligne avec effectifs et proportions, même si l'entrée est vide."""
    df = labeled.agg(F.count("*").alias("total"),
                     F.count(F.when(F.col("label") == 1, 1)).alias("positive"),
                     F.count(F.when(F.col("label") == 0, 1)).alias("negative"),
                     F.count(F.when(F.col("label").isNull(), 1)).alias("unknown"))
    for name in ("positive", "negative", "unknown"):
        df = df.withColumn(name + "_rate", F.when(F.col("total") > 0, F.col(name) / F.col("total")))
    return df


def profile_training_gusts(history):
    """Profil descriptif 2021–2023 uniquement ; ne choisit pas automatiquement le seuil."""
    train = history.filter((F.col("valid_time_utc") >= F.lit("2021-01-01").cast("timestamp")) &
                           (F.col("valid_time_utc") < F.lit("2024-01-01").cast("timestamp")))
    return train.agg(F.count("wind_gusts_kmh").alias("valid_gust_hours"),
                     F.min("wind_gusts_kmh").alias("min_kmh"),
                     F.expr("percentile_approx(wind_gusts_kmh, 0.5, 10000)").alias("p50_kmh"),
                     F.expr("percentile_approx(wind_gusts_kmh, 0.9, 10000)").alias("p90_kmh"),
                     F.expr("percentile_approx(wind_gusts_kmh, 0.99, 10000)").alias("p99_kmh"),
                     F.max("wind_gusts_kmh").alias("max_kmh"))
