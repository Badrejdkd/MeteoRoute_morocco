"""Cube historique Spark SQL : période UTC, zone et classe d'intensité observée."""
import argparse
from uuid import uuid4

from pyspark.sql import functions as F

from common.settings import DEFAULT_MODEL
from common.spark_session import get_spark
from analytics.build_facts import FACT_TABLE, ZONE_TABLE, DATE_TABLE
from analytics.build_kpis import (DEFAULT_THRESHOLD_MM, prepare_historical,
                                  check_dimensions, publish_snapshot)
from analytics.gold_utils import set_utc

CUBE_TABLE = "s3a://gold/cube_meteo_monthly"

# Le GROUPING_ID distingue les NULL de sous-totaux des valeurs de dimension.
CUBE_SQL = """
SELECT period_start, zone_id, intensity_class,
       grouping_id(period_start, zone_id, intensity_class) AS grouping_id,
       count(*) AS observed_hours,
       sum(CASE WHEN precip_valid THEN 1 ELSE 0 END) AS valid_precip_hours,
       sum(CASE WHEN intense THEN 1 ELSE 0 END) AS intense_hours,
       sum(CASE WHEN precip_valid THEN precipitation_mm END) AS precip_sum_mm,
       count(DISTINCT CASE WHEN intense THEN zone_id END) AS concerned_zones,
       max(source_model) AS source_model,
       max(threshold_mm_per_hour) AS threshold_mm_per_hour
FROM {view}
GROUP BY CUBE (period_start, zone_id, intensity_class)
HAVING count(*) > 0
"""


def build_cube(prepared):
    view = "r3_cube_" + uuid4().hex
    monthly = prepared.withColumn("period_start", F.trunc("date_key", "month"))
    monthly.createOrReplaceTempView(view)
    try:
        result = prepared.sparkSession.sql(CUBE_SQL.format(view=view))
    finally:
        prepared.sparkSession.catalog.dropTempView(view)
    return result


def run(spark, fact_table=FACT_TABLE, zone_table=ZONE_TABLE, date_table=DATE_TABLE,
        cube_table=CUBE_TABLE, model=DEFAULT_MODEL, threshold_mm=DEFAULT_THRESHOLD_MM):
    set_utc(spark)
    prepared = prepare_historical(spark.read.format("delta").load(fact_table), model, threshold_mm)
    if not prepared.limit(1).count():
        raise ValueError("Aucune donnée historique pour ce modèle")
    check_dimensions(prepared, spark.read.format("delta").load(zone_table), spark.read.format("delta").load(date_table))
    cube = build_cube(prepared)
    run_id = uuid4().hex
    print(f"run_id={run_id}", flush=True)
    publish_snapshot(cube, cube_table, run_id, "cube_spark_sql")
    print(f"publication terminée : {run_id}", flush=True)
    return run_id


def main():
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--fact-table", default=FACT_TABLE)
    p.add_argument("--zone-table", default=ZONE_TABLE)
    p.add_argument("--date-table", default=DATE_TABLE)
    p.add_argument("--cube-table", default=CUBE_TABLE)
    p.add_argument("--model", default=DEFAULT_MODEL)
    p.add_argument("--threshold-mm", type=float, default=DEFAULT_THRESHOLD_MM)
    a = p.parse_args()
    spark = get_spark("cube_spark_sql")
    try:
        run(spark, a.fact_table, a.zone_table, a.date_table, a.cube_table, a.model, a.threshold_mm)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
