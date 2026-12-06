"""Variables météo causales et assemblage d'un jeu ML historique."""
import argparse
from functools import reduce
import operator

from pyspark.sql import functions as F
from pyspark.sql.window import Window

from common.settings import DEFAULT_MODEL
from common.spark_session import get_spark
from analytics.build_facts import FACT_TABLE
from machine_learning.features.build_labels import (WEATHER_COLUMNS, DEFAULT_PRECIP_THRESHOLD,
    prepare_history, build_labels, label_summary, profile_training_gusts)
from machine_learning.training.split_temporal import assign_temporal_split, split_summary

LAGS = (1, 3, 6)
ROLLING_FEATURES = ("precipitation_sum_past_6h", "precipitation_avg_past_6h",
                    "temperature_avg_past_6h", "humidity_avg_past_6h",
                    "wind_speed_avg_past_6h", "gust_max_past_6h")
NUMERIC_FEATURES = (list(WEATHER_COLUMNS) +
                    [f"{name}_lag_{lag}h" for name in WEATHER_COLUMNS for lag in LAGS] +
                    list(ROLLING_FEATURES) + ["hour_utc", "day_of_week_utc", "month_utc"])
CATEGORICAL_FEATURES = ["zone_id", "season"]


def build_features(history):
    """Lags exacts et statistiques strictement antérieures, sans remplissage artificiel."""
    history.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    order = Window.partitionBy("zone_id").orderBy(F.col("valid_time_utc").cast("long"))
    df = history.select("zone_id", "valid_time_utc", "data_type", "source_model", *WEATHER_COLUMNS)
    expressions = {}
    for name in WEATHER_COLUMNS:
        for lag in LAGS:
            expressions[f"{name}_lag_{lag}h"] = F.max(name).over(order.rangeBetween(-lag * 3600, -lag * 3600))
    past = order.rangeBetween(-6 * 3600, -3600)
    def complete_aggregate(name, aggregate):
        return F.when(F.count(name).over(past) == 6, aggregate(F.col(name)).over(past))
    expressions.update({
        "precipitation_sum_past_6h": complete_aggregate("precipitation_mm", F.sum),
        "precipitation_avg_past_6h": complete_aggregate("precipitation_mm", F.avg),
        "temperature_avg_past_6h": complete_aggregate("temperature_c", F.avg),
        "humidity_avg_past_6h": complete_aggregate("relative_humidity_pct", F.avg),
        "wind_speed_avg_past_6h": complete_aggregate("wind_speed_kmh", F.avg),
        "gust_max_past_6h": complete_aggregate("wind_gusts_kmh", F.max),
    })
    df = df.withColumns(expressions)
    month = F.month("valid_time_utc")
    df = (df.withColumn("hour_utc", F.hour("valid_time_utc"))
          .withColumn("day_of_week_utc", F.dayofweek("valid_time_utc"))
          .withColumn("month_utc", month)
          .withColumn("season", F.when(month.isin(12, 1, 2), F.lit("winter"))
                      .when(month.isin(3, 4, 5), F.lit("spring"))
                      .when(month.isin(6, 7, 8), F.lit("summer")).otherwise(F.lit("autumn"))))
    missing = [F.when(F.col(name).isNull(), 1).otherwise(0) for name in NUMERIC_FEATURES + CATEGORICAL_FEATURES]
    return df.withColumn("feature_missing_count", reduce(operator.add, missing))


def build_dataset(fact, gust_threshold_kmh, precip_threshold_mm=DEFAULT_PRECIP_THRESHOLD,
                  source_model=DEFAULT_MODEL):
    """Conserve aussi les lignes exclues pour auditer labels, features et embargo."""
    history = prepare_history(fact, source_model)
    features = build_features(history)
    labels = build_labels(history, gust_threshold_kmh, precip_threshold_mm).select(
        "zone_id", "valid_time_utc", "label", "future_complete_hours", "label_horizon_end_utc",
        "precip_threshold_mm", "gust_threshold_kmh")
    df = assign_temporal_split(features.join(labels, ["zone_id", "valid_time_utc"], "inner"))
    return df.withColumn("training_eligible", F.col("split").isin("train", "validation", "test") &
                         F.col("label").isNotNull() & (F.col("feature_missing_count") == 0))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--fact-table", default=FACT_TABLE)
    parser.add_argument("--model", default=DEFAULT_MODEL)
    parser.add_argument("--precip-threshold-mm", type=float, default=DEFAULT_PRECIP_THRESHOLD)
    parser.add_argument("--gust-threshold-kmh", type=float)
    parser.add_argument("--output", help="Chemin Delta nouveau pour les seules lignes admissibles")
    parser.add_argument("--profile-only", action="store_true", help="Profil des rafales sur train 2021–2023")
    args = parser.parse_args()
    if not args.profile_only and (args.gust_threshold_kmh is None or not args.output):
        parser.error("--gust-threshold-kmh et --output sont requis hors --profile-only")
    spark = get_spark("build_ml_features")
    try:
        fact = spark.read.format("delta").load(args.fact_table)
        if args.profile_only:
            profile_training_gusts(prepare_history(fact, args.model)).show(truncate=False)
            return
        df = build_dataset(fact, args.gust_threshold_kmh, args.precip_threshold_mm, args.model)
        print("Labels et qualité des ensembles (lignes exclues comprises) :")
        label_summary(df).show(truncate=False)
        for row in split_summary(df).orderBy("split").collect():
            print(row.asDict())
            if row.split in ("train", "validation", "test"):
                if row.eligible == 0:
                    print(f"ATTENTION : aucun exemple admissible dans {row.split}")
                elif row.eligible_positive == 0 or row.eligible_negative == 0:
                    print(f"ATTENTION : une seule classe admissible dans {row.split}")
        eligible = df.filter(F.col("training_eligible"))
        if not eligible.limit(1).count():
            raise ValueError("Aucune ligne admissible à publier")
        eligible.write.format("delta").mode("errorifexists").save(args.output)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
