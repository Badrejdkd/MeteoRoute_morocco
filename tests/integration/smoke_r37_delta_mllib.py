"""Test Linux isolé Delta/MLlib ; aucune connexion MinIO ni donnée réelle.

À exécuter dans le conteneur ingestion avec local[2] et un driver de 2 Go.
Les chemins sont créés dans un répertoire temporaire local et supprimés à la fin.
"""
import importlib.metadata
from pathlib import Path
import tempfile
import time

from delta.tables import DeltaTable
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import LogisticRegression
from pyspark.ml.feature import VectorAssembler
from pyspark.sql import SparkSession, functions as F

from analytics.gold_utils import merge_delta


def timed(name, operation):
    start = time.perf_counter()
    try:
        result = operation()
    except Exception:
        print(f"ECHEC {name} ({time.perf_counter() - start:.2f} s)", flush=True)
        raise
    print(f"OK {name} ({time.perf_counter() - start:.2f} s)", flush=True)
    return result


def main():
    started = time.perf_counter()
    spark = (SparkSession.builder.appName("r37-delta-mllib-smoke")
             .config("spark.sql.shuffle.partitions", "2")
             .config("spark.databricks.delta.snapshotPartitions", "2")
             .config("spark.ui.enabled", "false").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        print(f"Spark={spark.version} Hadoop={spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion()} "
              f"delta-spark={importlib.metadata.version('delta-spark')}", flush=True)
        print(f"Master={spark.sparkContext.master} driver={spark.sparkContext.getConf().get('spark.driver.memory', 'non défini')}", flush=True)
        if spark.sparkContext.master != "local[2]":
            raise RuntimeError("Ce test exige Spark local[2]")
        with tempfile.TemporaryDirectory(prefix="meteoroute-r37-") as tmp:
            root = Path(tmp)
            path = str(root / "delta")
            model_path = str(root / "model")
            condition = "target.id = source.id"

            def df(values):
                return spark.createDataFrame(values, "id long, valeur long")

            def contents():
                return {r.id: r.valeur for r in spark.read.format("delta").load(path).collect()}

            def initial():
                merge_delta(df([(1, 10)]), path, condition)
                assert contents() == {1: 10}
            timed("création et lecture Delta", initial)

            def insert():
                merge_delta(df([(2, 20)]), path, condition)
                assert contents() == {1: 10, 2: 20}
            timed("MERGE insertion", insert)

            def replay():
                merge_delta(df([(2, 20)]), path, condition)
                frame = spark.read.format("delta").load(path)
                assert frame.count() == frame.select("id").distinct().count() == 2
                assert contents() == {1: 10, 2: 20}
                metrics = DeltaTable.forPath(spark, path).history(1).select("operationMetrics").first()[0]
                for key in ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted"):
                    assert int(metrics[key]) == 0, f"{key}={metrics[key]}"
            timed("MERGE rejeu sans doublon ni modification", replay)

            def update():
                merge_delta(df([(2, 25)]), path, condition)
                assert contents() == {1: 10, 2: 25}
            timed("MERGE mise à jour", update)

            data = (spark.range(12).withColumn("x", (F.col("id") % 3).cast("double"))
                    .withColumn("label", (F.col("id") % 2).cast("double")))
            pipeline = Pipeline(stages=[VectorAssembler(inputCols=["x"], outputCol="features"),
                                        LogisticRegression(maxIter=3)])
            model = timed("apprentissage synthétique", lambda: pipeline.fit(data))
            before = model.transform(data).orderBy("id").select("prediction", "probability").collect()
            timed("sauvegarde PipelineModel", lambda: model.write().save(model_path))
            loaded = timed("relecture PipelineModel", lambda: PipelineModel.load(model_path))
            after = loaded.transform(data).orderBy("id").select("prediction", "probability").collect()
            assert len(before) == len(after) == 12
            for a, b in zip(before, after):
                assert a.prediction == b.prediction
                assert all(abs(float(x) - float(y)) < 1e-12 for x, y in zip(a.probability, b.probability))
            print("OK prédictions et probabilités identiques après relecture", flush=True)
    finally:
        spark.stop()
        print(f"Durée totale : {time.perf_counter() - started:.2f} s", flush=True)


if __name__ == "__main__":
    main()
