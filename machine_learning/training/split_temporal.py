"""Découpage UTC : train 2021–2023, validation 2024, test 2025."""
from pyspark.sql import functions as F


def assign_temporal_split(df):
    """Les trois heures suivant t doivent toutes rester dans le même ensemble."""
    df.sparkSession.conf.set("spark.sql.session.timeZone", "UTC")
    t = F.col("valid_time_utc")
    end = t + F.expr("INTERVAL 3 HOURS")
    a = F.lit("2021-01-01 00:00:00").cast("timestamp")
    b = F.lit("2024-01-01 00:00:00").cast("timestamp")
    c = F.lit("2025-01-01 00:00:00").cast("timestamp")
    d = F.lit("2026-01-01 00:00:00").cast("timestamp")
    return df.withColumn("split", F.when((t >= a) & (t < b) & (end < b), "train")
                         .when((t >= b) & (t < c) & (end < c), "validation")
                         .when((t >= c) & (t < d) & (end < d), "test")
                         .when((t >= a) & (t < d), "embargo")
                         .otherwise("out_of_scope"))


def split_summary(df):
    """Effectifs de tous les labels, plus taux sur les labels connus par partition."""
    grouped = df.groupBy("split").agg(F.count("*").alias("total"),
             F.count(F.when(F.col("label") == 1, 1)).alias("positive"),
             F.count(F.when(F.col("label") == 0, 1)).alias("negative"),
             F.count(F.when(F.col("label").isNull(), 1)).alias("unknown"),
             F.count(F.when(F.col("training_eligible"), 1)).alias("eligible"),
             F.count(F.when(F.col("training_eligible") & (F.col("label") == 1), 1)).alias("eligible_positive"),
             F.count(F.when(F.col("training_eligible") & (F.col("label") == 0), 1)).alias("eligible_negative"))
    splits = df.sparkSession.range(1).select(F.explode(F.array(*[F.lit(name) for name in
        ("train", "validation", "test", "embargo", "out_of_scope")])).alias("split"))
    grouped = splits.join(grouped, "split", "left").fillna(0, subset=["total", "positive", "negative", "unknown", "eligible", "eligible_positive", "eligible_negative"])
    for name in ("positive", "negative", "unknown"):
        grouped = grouped.withColumn(name + "_rate_total", F.when(F.col("total") > 0,
                                                                   F.col(name) / F.col("total")))
    return (grouped.withColumn("positive_rate_known", F.when(F.col("positive") + F.col("negative") > 0,
                            F.col("positive") / (F.col("positive") + F.col("negative"))))
            .withColumn("eligible_positive_rate", F.when(F.col("eligible") > 0,
                                                         F.col("eligible_positive") / F.col("eligible")))
            .withColumn("eligible_negative_rate", F.when(F.col("eligible") > 0,
                                                         F.col("eligible_negative") / F.col("eligible"))))
