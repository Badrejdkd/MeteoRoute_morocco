"""Utilitaires de validation et publication Delta des tables R3."""
from pyspark.sql import functions as F

from common.spark_session import table_exists


def validate_keys(df, keys):
    """Refuser les clés nulles et les doublons plutôt que les masquer."""
    missing = None
    for key in keys:
        invalid = F.col(key).isNull()
        missing = invalid if missing is None else missing | invalid
    if df.filter(missing).limit(1).count():
        raise ValueError(f"Clé critique nulle : {keys}")
    if df.groupBy(*keys).count().filter(F.col("count") > 1).limit(1).count():
        raise ValueError(f"Clé dupliquée : {keys}")


def merge_delta(df, path, condition):
    """MERGE sans suppression ; ne modifie une ligne que si son contenu change."""
    from delta.tables import DeltaTable

    if not table_exists(df.sparkSession, path, "delta"):
        df.write.format("delta").mode("errorifexists").save(path)
        return
    compare = [c for c in df.columns if c not in ("gold_ingested_at_utc", "gold_job")]
    changed = " OR ".join(f"NOT (target.`{c}` <=> source.`{c}`)" for c in compare)
    (DeltaTable.forPath(df.sparkSession, path).alias("target")
     .merge(df.alias("source"), condition)
     .whenMatchedUpdateAll(condition=changed)
     .whenNotMatchedInsertAll().execute())


def set_utc(spark):
    spark.conf.set("spark.sql.session.timeZone", "UTC")
