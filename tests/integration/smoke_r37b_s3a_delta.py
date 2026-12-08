"""Test isolé MinIO/S3A/Delta R3.7-B ; ne supprime jamais le bucket créé.

Exécuter dans ingestion avec --env-from-file .env et Spark local[2]. Chaque appel
crée un bucket dédié et un préfixe aléatoire, jamais bronze, silver ou gold.
"""
import importlib.metadata
import os
import time
from uuid import uuid4

import boto3
from botocore.config import Config
from delta.tables import DeltaTable
from pyspark.sql import types as T

from analytics.gold_utils import merge_delta
from common import storage
from common.spark_session import get_spark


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
    total = time.perf_counter()
    endpoint = os.environ.get("S3_ENDPOINT")
    if endpoint != "http://minio:9000":
        raise ValueError("Ce test exige l'endpoint Compose http://minio:9000")
    if not os.environ.get("MINIO_ROOT_USER") or not os.environ.get("MINIO_ROOT_PASSWORD"):
        raise ValueError("Identifiants administrateur absents de l'environnement du conteneur")
    token = uuid4().hex
    bucket = "meteoroute-r37b-" + token[:20]
    prefix = "run-" + token + "/"
    uri = f"s3a://{bucket}/{prefix}delta"
    admin = boto3.client("s3", endpoint_url=endpoint, region_name="us-east-1",
                         aws_access_key_id=os.environ["MINIO_ROOT_USER"],
                         aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
                         config=Config(s3={"addressing_style": "path"}, connect_timeout=10, read_timeout=60))
    names = {entry["Name"] for entry in admin.list_buckets()["Buckets"]}
    if bucket in names:
        raise RuntimeError("Le bucket aléatoire existe déjà ; aucune écriture effectuée")
    timed("création du bucket dédié", lambda: admin.create_bucket(Bucket=bucket))
    print(f"BUCKET={bucket} PREFIX={prefix} URI={uri}", flush=True)
    client = storage.client()

    def check_empty():
        client.head_bucket(Bucket=bucket)
        response = client.list_objects_v2(Bucket=bucket, Prefix=prefix, MaxKeys=1)
        if response.get("KeyCount", 0):
            raise RuntimeError("Préfixe non vide ; arrêt avant écriture")
    timed("droits de lecture et préfixe vide", check_empty)

    spark = get_spark("r37b-s3a-delta", {"spark.sql.shuffle.partitions": "2",
        "spark.databricks.delta.snapshotPartitions": "2", "spark.ui.enabled": "false"})
    try:
        hadoop = spark.sparkContext._jsc.hadoopConfiguration()
        print(f"Spark={spark.version} Hadoop={spark._jvm.org.apache.hadoop.util.VersionInfo.getVersion()} "
              f"delta-spark={importlib.metadata.version('delta-spark')} "
              f"master={spark.sparkContext.master}", flush=True)
        if spark.sparkContext.master != "local[2]" or hadoop.get("fs.s3a.endpoint") != endpoint:
            raise RuntimeError("Master ou endpoint S3A inattendu")
        if hadoop.get("fs.s3a.path.style.access") != "true":
            raise RuntimeError("S3A path-style non activé")
        expected = T.StructType([T.StructField("id", T.LongType(), True), T.StructField("valeur", T.LongType(), True)])

        def frame(rows):
            return spark.createDataFrame(rows, expected)

        def read(session=spark):
            table = session.read.format("delta").load(uri)
            if table.schema != expected:
                raise AssertionError(f"Schéma inattendu : {table.schema.simpleString()}")
            return {row.id: row.valeur for row in table.collect()}, table.count()

        condition = "target.id = source.id"
        def initial():
            merge_delta(frame([(1, 10)]), uri, condition)
            assert read() == ({1: 10}, 1)
        timed("écriture et lecture Delta S3A", initial)

        def insert():
            merge_delta(frame([(2, 20)]), uri, condition)
            assert read() == ({1: 10, 2: 20}, 2)
        timed("MERGE insertion", insert)

        def replay():
            merge_delta(frame([(2, 20)]), uri, condition)
            assert read() == ({1: 10, 2: 20}, 2)
            metrics = DeltaTable.forPath(spark, uri).history(1).select("operationMetrics").first()[0]
            for key in ("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted"):
                assert int(metrics[key]) == 0, f"{key}={metrics[key]}"
        timed("rejeu sans doublon ni modification", replay)

        def update():
            merge_delta(frame([(2, 25)]), uri, condition)
            assert read() == ({1: 10, 2: 25}, 2)
        timed("MERGE mise à jour", update)

        def verify_fresh_session():
            new_session = spark.newSession()
            assert read(new_session) == ({1: 10, 2: 25}, 2)
        timed("relecture depuis une nouvelle session SQL", verify_fresh_session)

        def verify_log():
            response = client.list_objects_v2(Bucket=bucket, Prefix=prefix + "delta/_delta_log/", MaxKeys=1)
            if not response.get("KeyCount", 0):
                raise AssertionError("_delta_log absent")
        timed("présence du journal Delta", verify_log)
    finally:
        spark.stop()
        print(f"Durée totale : {time.perf_counter() - total:.2f} s", flush=True)
        print(f"Bucket conservé : {bucket} ; préfixe : {prefix}", flush=True)


if __name__ == "__main__":
    main()
