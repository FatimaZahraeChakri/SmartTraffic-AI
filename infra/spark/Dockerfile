# Image légère Apache Spark 3.5.3 + Delta Lake 3.2.1 + connecteur Kafka
# Compatible avec l'architecture Lambda (Batch + Structured Streaming)

FROM python:3.11-slim

ENV DEBIAN_FRONTEND=noninteractive \
    PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PYTHONPATH=/app \
    PYSPARK_PYTHON=python3 \
    PYSPARK_DRIVER_PYTHON=python3 \
    IVY_CACHE_DIR=/opt/ivy_cache

# Java requis par Apache Spark (JVM) + curl pour utilitaires éventuels
RUN apt-get update && \
    apt-get install -y --no-install-recommends default-jre-headless procps && \
    rm -rf /var/lib/apt/lists/*

# Détection automatique de JAVA_HOME quelle que soit l'architecture (amd64/arm64)
RUN ln -s "$(dirname $(dirname $(readlink -f $(which java))))" /opt/java
ENV JAVA_HOME=/opt/java \
    PATH="/opt/java/bin:${PATH}"

# Dépendances Python pour Phase 4 (Spark + Delta Lake) et analyse tabulaire
RUN pip install --no-cache-dir \
    pyspark==3.5.3 \
    delta-spark==3.2.1 \
    pandas==2.1.4 \
    numpy==1.26.4 \
    pyarrow==18.1.0 \
    great-expectations==1.3.8 \
    mlflow==2.19.0

RUN pip install --no-cache-dir psycopg2-binary==2.9.10

# Pré-téléchargement des JARs Spark (Delta Lake + Kafka connector)
# pour que les jobs démarrent vite et fonctionnent hors ligne
RUN mkdir -p "${IVY_CACHE_DIR}" && \
    python3 -c "\
from pyspark.sql import SparkSession; \
s = SparkSession.builder \
    .appName('cache-jars') \
    .master('local[1]') \
    .config('spark.jars.ivy', '/opt/ivy_cache') \
    .config('spark.jars.packages', 'io.delta:delta-spark_2.12:3.2.1,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3') \
    .getOrCreate(); \
s.stop(); \
print('JARs Delta Lake et Kafka pré-cachés avec succès.')"

WORKDIR /app

CMD ["tail", "-f", "/dev/null"]
