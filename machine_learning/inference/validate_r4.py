
"""R4 - Validation des résultats historiques de vigilance."""

from common.spark_session import get_spark
from machine_learning.inference.build_fact_vigilance import (
    read_complete_run,
)

BASE = "s3a://gold/r4-handoff-bf8449f-20261207/gold/"

RUN_ID = "r37d7_20261207_full_01"


def main():
    spark = get_spark("R4_validate_vigilance")

    try:
        facts = read_complete_run(
            spark,
            BASE + "fact_vigilance",
            BASE + "fact_vigilance_manifest",
            RUN_ID,
        )

        count = facts.count()
        zones = facts.select("zone_id").distinct().count()

        if count != 131400:
            raise ValueError(f"Nombre de lignes incorrect : {count}")

        if zones != 15:
            raise ValueError(f"Nombre de zones incorrect : {zones}")

        print("=" * 50)
        print("VALIDATION R4 - VIGILANCE HISTORIQUE")
        print("=" * 50)
        print(f"Run : {RUN_ID}")
        print(f"Nombre de lignes : {count}")
        print(f"Nombre de zones : {zones}")

        facts.groupBy("predicted_class").count().show()

        print("VALIDATION_R4_OK")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
