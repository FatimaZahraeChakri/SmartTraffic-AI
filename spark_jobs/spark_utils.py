"""
Utilitaires partagés Apache Spark + Delta Lake pour SmartTraffic AI.

Centralise la création de `SparkSession` avec :
- Extensions Delta Lake (`DeltaSparkSessionExtension` + `DeltaCatalog`).
- JARs pré-cachés dans `/opt/ivy_cache` (démarrage rapide, hors ligne).
- Réglages adaptés au mode local (shuffle partitions réduites, mémoire maîtrisée).
"""

from __future__ import annotations

import os
from pathlib import Path

from pyspark.sql import SparkSession

DEFAULT_PACKAGES = (
    "io.delta:delta-spark_2.12:3.2.1,"
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3"
)

LAKEHOUSE_DIR = Path(os.getenv("LAKEHOUSE_DIR", "/app/data/lakehouse"))
HISTORICAL_DIR = Path(os.getenv("HISTORICAL_DIR", "/app/data/historical"))
KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "traffic-events")


def get_spark_session(app_name: str, shuffle_partitions: int = 4) -> SparkSession:
    """Crée et retourne une SparkSession configurée pour Delta Lake et Kafka."""
    driver_memory = os.getenv("SPARK_DRIVER_MEMORY", "1536m")
    ivy_cache = os.getenv("IVY_CACHE_DIR", "/opt/ivy_cache")

    spark = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.jars.ivy", ivy_cache)
        .config("spark.jars.packages", DEFAULT_PACKAGES)
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
