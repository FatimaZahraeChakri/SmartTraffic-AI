"""
Couche Bronze Streaming (Speed Layer) — Kafka -> Delta Lake.

Lit les événements JSON publiés dans le topic Kafka `traffic-events` avec
Spark Structured Streaming, conserve les métadonnées Kafka (partition, offset,
horodatage d'ingestion) et écrit les données brutes en format Delta Lake.

Le checkpoint Spark garantit la reprise exacte au dernier offset traité en cas
de redémarrage (aucune perte ni relecture en double).
"""

from __future__ import annotations

import argparse

from pyspark.sql import functions as F
from pyspark.sql.types import (
    DoubleType,
    IntegerType,
    StringType,
    StructField,
    StructType,
)

from spark_jobs.spark_utils import (
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC,
    LAKEHOUSE_DIR,
    get_spark_session,
)

EVENT_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), True),
        StructField("camera_id", StringType(), True),
        StructField("video_source", StringType(), True),
        StructField("frame_index", IntegerType(), True),
        StructField("video_time_sec", DoubleType(), True),
        StructField("timestamp_utc", StringType(), True),
        StructField("track_id", IntegerType(), True),
        StructField("vehicle_class", StringType(), True),
        StructField("confidence", DoubleType(), True),
        StructField("direction", StringType(), True),
        StructField("counting_gate_id", StringType(), True),
        StructField("counting_mode", StringType(), True),
        StructField("schema_version", IntegerType(), True),
        StructField("direction_vector", StructType([
            StructField("dx", DoubleType(), True), StructField("dy", DoubleType(), True)
        ]), True),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="SmartTraffic AI - Streaming Kafka vers Delta Lake Bronze"
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=KAFKA_BOOTSTRAP_SERVERS,
        help="Adresse interne du broker Kafka (ex: kafka:29092).",
    )
    parser.add_argument("--topic", default=KAFKA_TOPIC, help="Topic Kafka source.")
    parser.add_argument(
        "--output",
        default=str(LAKEHOUSE_DIR / "bronze" / "traffic_events_stream"),
        help="Chemin Delta Lake cible (couche Bronze).",
    )
    parser.add_argument(
        "--checkpoint",
        default=str(LAKEHOUSE_DIR / "bronze" / "_checkpoints" / "traffic_events_stream"),
        help="Chemin du checkpoint Structured Streaming.",
    )
    parser.add_argument(
        "--once",
        action="store_true",
        help="Traiter tous les messages disponibles puis s'arrêter (availableNow).",
    )
    parser.add_argument(
        "--trigger-seconds",
        type=int,
        default=5,
        help="Intervalle de micro-batch en mode continu.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    spark = get_spark_session("SmartTrafficAI-KafkaToBronze")

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", args.bootstrap_servers)
        .option("subscribe", args.topic)
        .option("startingOffsets", "earliest")
        .load()
    )

    parsed_stream = (
        raw_stream.select(
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_json"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("timestamp").alias("kafka_timestamp"),
        )
        .withColumn("payload", F.from_json(F.col("raw_json"), EVENT_SCHEMA))
        .select(
            "kafka_key",
            "kafka_partition",
            "kafka_offset",
            "kafka_timestamp",
            "raw_json",
            "payload.*",
        )
        .withColumn("ingested_at", F.current_timestamp())
    )

    writer = (
        parsed_stream.writeStream.format("delta")
        .outputMode("append")
        .option("checkpointLocation", args.checkpoint)
        .option("mergeSchema", "true")
    )

    if args.once:
        print(
            f"Ingestion Bronze (--once) : Kafka '{args.topic}' -> Delta '{args.output}'"
        )
        query = writer.trigger(availableNow=True).start(args.output)
        query.awaitTermination()
    else:
        print(
            f"Ingestion Bronze (continu {args.trigger_seconds}s) : "
            f"Kafka '{args.topic}' -> Delta '{args.output}'"
        )
        query = writer.trigger(
            processingTime=f"{args.trigger_seconds} seconds"
        ).start(args.output)
        query.awaitTermination()

    # Vérification immédiate du contenu de la table Delta Bronze
    bronze_df = spark.read.format("delta").load(args.output)
    total = bronze_df.count()
    print(f"\n=== Couche Bronze Streaming : {total} ligne(s) dans '{args.output}' ===")
    bronze_df.select(
        "kafka_partition",
        "kafka_offset",
        "event_id",
        "camera_id",
        "vehicle_class",
        "confidence",
        "direction",
    ).orderBy("kafka_partition", "kafka_offset").show(20, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
