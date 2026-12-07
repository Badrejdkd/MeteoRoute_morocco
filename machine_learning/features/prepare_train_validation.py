"""Préparer train/validation sans calculer de métriques sur 2025."""
import argparse
from pyspark.sql import functions as F
from common.spark_session import get_spark
from analytics.build_facts import FACT_TABLE
from machine_learning.features.build_features import build_dataset


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--fact-table', default=FACT_TABLE)
    parser.add_argument('--gust-threshold-kmh', type=float, required=True)
    parser.add_argument('--precip-threshold-mm', type=float, default=10.0)
    parser.add_argument('--output', required=True, help='Nouveau chemin Delta ; aucune écriture si déjà présent')
    args = parser.parse_args()
    spark = get_spark('prepare_train_validation')
    spark.conf.set('spark.sql.session.timeZone', 'UTC')
    try:
        # Le filtre précède build_dataset et toutes ses vérifications et statistiques.
        fact = spark.read.format('delta').load(args.fact_table).filter(
            (F.col('valid_time_utc') >= F.lit('2021-01-01').cast('timestamp')) &
            (F.col('valid_time_utc') < F.lit('2025-01-01').cast('timestamp')))
        dataset = build_dataset(fact, args.gust_threshold_kmh, args.precip_threshold_mm)
        train_val = dataset.filter(F.col('split').isin('train', 'validation'))
        (train_val.groupBy('split').agg(F.count('*').alias('rows'),
            F.count(F.when(F.col('training_eligible'), 1)).alias('eligible'),
            F.count(F.when(F.col('training_eligible') & (F.col('label') == 1), 1)).alias('positive'),
            F.count(F.when(F.col('training_eligible') & (F.col('label') == 0), 1)).alias('negative'),
            F.count(F.when(F.col('label').isNull(), 1)).alias('unknown')).orderBy('split').show())
        eligible = train_val.filter(F.col('training_eligible'))
        if not eligible.limit(1).count():
            raise ValueError('Aucune ligne admissible dans train ou validation')
        eligible.write.format('delta').mode('errorifexists').save(args.output)
    finally:
        spark.stop()


if __name__ == '__main__':
    main()
