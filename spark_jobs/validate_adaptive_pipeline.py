"""Valide un flux Kafka de test dans un Lakehouse isolé."""

import argparse
import os
from pathlib import Path
import time
from unittest.mock import patch

from pyspark.sql import functions as F
from spark_jobs.batch.build_medallion import build_stream_silver_and_gold, VALID_CLASSES, VALID_DIRECTIONS
from spark_jobs.spark_utils import get_spark_session


def validate_postgres(df):
    import psycopg2
    from spark_jobs.monitoring import publish_dashboard_data as publisher

    rows = [tuple(row) for row in publisher.event_projection(df)
            .select(*publisher.TABLES["traffic_events"][1]).toLocalIterator()]
    conn = psycopg2.connect(os.environ["SMARTTRAFFIC_DB_DSN"])
    try:
        with conn.cursor() as cursor:
            for table, (schema, _, _, _) in publisher.TABLES.items():
                cursor.execute(f"CREATE TEMP TABLE {table} ({schema})")
            cursor.execute("""CREATE TEMP TABLE model_metrics
                (model text, accuracy double precision, f1_macro double precision,
                 f1_weighted double precision, f1_high double precision, f1_heavy double precision)""")
            cursor.execute("""CREATE TEMP TABLE pipeline_publications
                (history_rows integer, event_rows integer, prediction_rows integer, duration_seconds double precision)""")
        with patch.object(publisher.psycopg2, "connect", return_value=conn):
            publisher.publish_snapshot({"traffic_history": [], "traffic_events": rows,
                                        "traffic_predictions": []}, [], time.monotonic())
        with conn.cursor() as cursor:
            cursor.execute("SELECT count(*) FROM traffic_events WHERE counting_gate_id IS NOT NULL AND direction_dx IS NOT NULL")
            if cursor.fetchone()[0] != len(rows):
                raise ValueError("Métadonnées de comptage absentes de PostgreSQL.")
        print(f"Publication PostgreSQL temporaire validée : {len(rows)} événements.")
    finally:
        conn.close()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--root", required=True, help="Répertoire de validation isolé dans le conteneur.")
    parser.add_argument("--test-postgres", action="store_true", help="Tester la publication dans des tables temporaires.")
    parser.add_argument("--publish-only", action="store_true", help="Relire les couches déjà validées.")
    args = parser.parse_args()
    root = Path(args.root)
    spark = get_spark_session("SmartTraffic-AdaptiveValidation")
    try:
        if args.publish_only:
            bronze, silver, gold = (spark.read.format("delta").load(str(root / layer)).count()
                                    for layer in ("bronze", "silver", "gold"))
        else:
            bronze, silver, gold = build_stream_silver_and_gold(
                spark, root / "bronze", root / "silver", root / "gold")
        df = spark.read.format("delta").load(str(root / "silver"))
        invalid = df.filter(
            ~F.col("vehicle_class").isin(VALID_CLASSES) |
            ~F.col("direction").isin(VALID_DIRECTIONS) |
            F.col("counting_gate_id").isNull() |
            F.col("direction_vector").isNull() |
            (F.col("schema_version") != 2)
        ).count()
        if not silver or invalid:
            raise ValueError(f"Validation échouée : silver={silver}, invalides={invalid}")
        print(f"Validation adaptive réussie. Bronze={bronze}, Silver={silver}, Gold={gold}")
        df.groupBy("direction", "counting_gate_id").count().show(truncate=False)
        if args.test_postgres:
            validate_postgres(df)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
