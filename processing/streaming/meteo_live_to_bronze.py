"""Voie temps réel — Kafka (meteo-maroc-live) -> table Delta Bronze, en Structured Streaming.

Lancé automatiquement par le service `spark-streaming` (profil speed) de docker-compose.

Entrée  : topic Kafka $KAFKA_TOPIC_METEO (contrat : ingestion/open_meteo/kafka_contract.py)
Sortie  : s3a://bronze/meteo_forecast_raw   (Delta, append-only, partitionné par ingest_date)
Checkpt : s3a://bronze/_checkpoints/meteo_forecast_raw
Grain   : 1 ligne = 1 message Kafka = 1 réponse Forecast (ou 1 heure rejouée) pour 1 zone.

Garanties : le checkpoint (offsets Kafka) + le puits Delta transactionnel assurent qu'un
message n'est écrit qu'une fois, même après un redémarrage du conteneur. Une nouvelle
interrogation de l'API qui renvoie les mêmes valeurs crée une nouvelle ligne
(fetched_at_utc différent) : la déduplication métier est faite en Silver (CDC §4.2).
"""

from __future__ import annotations

import argparse
import sys

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from common import settings
from common.spark_session import get_spark

JOB_NAME = "meteo_live_to_bronze"

BRONZE_COLUMNS = [
    "zone_id", "data_type", "source", "endpoint", "source_model", "collector",
    "fetched_at_utc", "request_url", "http_status", "schema_version",
    "message_key", "payload_json", "payload_sha256", "payload_bytes", "headers",
    "kafka_topic", "kafka_partition", "kafka_offset", "kafka_timestamp",
    "bronze_ingested_at_utc", "ingest_date", "bronze_job",
]


def _header(name: str) -> Column:
    return F.col("headers_map").getItem(name)


def parse_kafka_records(raw: DataFrame) -> DataFrame:
    """Transforme les colonnes de la source Kafka en lignes Bronze (fonction pure, testée).

    Attend le schéma Spark de la source Kafka avec includeHeaders=true :
    key, value (binary), topic, partition, offset, timestamp, headers array<struct<key,value>>.
    """
    with_map = raw.withColumn(
        "headers_map",
        F.when(
            F.col("headers").isNotNull(),
            F.map_from_entries(
                F.transform("headers", lambda h: F.struct(
                    h["key"].alias("key"), F.decode(h["value"], "UTF-8").alias("value")))
            ),
        ),
    )
    key = F.decode(F.col("key"), "UTF-8")
    return with_map.select(
        F.coalesce(_header("zone_id"), key).alias("zone_id"),
        F.coalesce(_header("data_type"), F.lit("unknown")).alias("data_type"),
        _header("source").alias("source"),
        _header("endpoint").alias("endpoint"),
        _header("source_model").alias("source_model"),
        _header("collector").alias("collector"),
        F.to_timestamp(_header("fetched_at_utc")).alias("fetched_at_utc"),
        _header("request_url").alias("request_url"),
        _header("http_status").cast("int").alias("http_status"),
        _header("schema_version").alias("schema_version"),
        key.alias("message_key"),
        F.decode(F.col("value"), "UTF-8").alias("payload_json"),
        F.sha2(F.col("value"), 256).alias("payload_sha256"),
        F.length(F.col("value")).alias("payload_bytes"),
        F.col("headers_map").alias("headers"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.current_timestamp().alias("bronze_ingested_at_utc"),
        F.to_date(F.current_timestamp()).alias("ingest_date"),
        F.lit(JOB_NAME).alias("bronze_job"),
    ).select(*BRONZE_COLUMNS)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--topic", default=None)
    parser.add_argument("--table", default=None)
    parser.add_argument("--checkpoint", default=None)
    parser.add_argument("--trigger", default=settings.env("STREAM_TRIGGER", "1 minute"),
                        help="Intervalle des micro-batchs (objectif CDC : visible en <= 2 min)")
    parser.add_argument("--starting-offsets", default="earliest",
                        help="earliest au premier démarrage ; ensuite le checkpoint fait foi")
    args = parser.parse_args(argv)

    topic = args.topic or settings.kafka_topic_meteo()
    table = args.table or settings.bronze_uri(settings.TABLE_METEO_FORECAST)
    checkpoint = args.checkpoint or settings.bronze_uri(settings.CHECKPOINTS_PREFIX,
                                                        settings.TABLE_METEO_FORECAST)

    spark = get_spark(JOB_NAME, {
        "spark.databricks.delta.properties.defaults.appendOnly": "true",
        "spark.sql.mapKeyDedupPolicy": "LAST_WIN",   # en-tête Kafka répété -> dernière valeur
        "spark.sql.shuffle.partitions": "2",
    })

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", settings.kafka_bootstrap())
           .option("subscribe", topic)
           .option("startingOffsets", args.starting_offsets)
           .option("includeHeaders", "true")
           .option("failOnDataLoss", "false")
           .option("maxOffsetsPerTrigger", "5000")
           .load())

    query = (parse_kafka_records(raw).writeStream
             .queryName(JOB_NAME)
             .format("delta")
             .outputMode("append")
             .option("checkpointLocation", checkpoint)
             .partitionBy("ingest_date")
             .trigger(processingTime=args.trigger)
             .start(table))

    print(f"[{JOB_NAME}] {topic} -> {table} (checkpoint {checkpoint}, trigger {args.trigger})")
    query.awaitTermination()
    return 0


if __name__ == "__main__":
    sys.exit(main())
