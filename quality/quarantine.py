"""Gestion des données rejetées par les pipelines Silver."""

from __future__ import annotations

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from delta.tables import DeltaTable

from common.spark_session import table_exists


def write_quarantine(
    rejected: DataFrame,
    table: str,
    job_name: str,
) -> int:
    """Enregistre les rejets sans réinsérer les mêmes erreurs."""

    count = rejected.count()

    if count == 0:
        print(f"[{job_name}] Aucun rejet pour {table}")
        return 0

    identity_columns = sorted(rejected.columns)

    identity_columns = [
        column for column in identity_columns
        if column not in [
            "silver_ingested_at_utc",
            "quarantined_at_utc",
        ]
    ]

    quarantine = (
        rejected
        .withColumn(
            "rejection_id",
            F.sha2(
                F.to_json(
                    F.struct(*[
                        F.col(column)
                        for column in identity_columns
                    ]),
                    {"ignoreNullFields": "false"},
                ),
                256,
            ),
        )
        .withColumn(
            "quarantined_at_utc",
            F.current_timestamp(),
        )
        .withColumn(
            "quarantine_job",
            F.lit(job_name),
        )
        .dropDuplicates(["rejection_id"])
    )

    if table_exists(rejected.sparkSession, table, "delta"):
        target = DeltaTable.forPath(
            rejected.sparkSession,
            table,
        )

        (
            target.alias("target")
            .merge(
                quarantine.alias("source"),
                "target.rejection_id = source.rejection_id",
            )
            .whenNotMatchedInsertAll()
            .execute()
        )

    else:
        (
            quarantine.write
            .format("delta")
            .mode("errorifexists")
            .save(table)
        )

    print(
        f"[{job_name}] {count} rejet(s) traité(s) "
        f"pour {table}"
    )

    return count