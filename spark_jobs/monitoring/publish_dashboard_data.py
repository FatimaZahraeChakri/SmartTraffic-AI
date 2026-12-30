"""Publie un instantané Delta dans PostgreSQL pour Superset et Grafana."""

import json
import os
import time

import psycopg2
from psycopg2.extras import execute_values

from spark_jobs.spark_utils import LAKEHOUSE_DIR, get_spark_session

TABLES = {
    "traffic_history": (
        "seq_idx integer, event_time timestamp, day_of_week text, hour integer, "
        "car_count integer, bike_count integer, bus_count integer, truck_count integer, "
        "total_vehicles integer, traffic_situation text",
        ["seq_idx", "event_timestamp", "day_of_week", "hour", "car_count", "bike_count",
         "bus_count", "truck_count", "total_vehicles", "traffic_situation"],
        "silver/traffic_historical",
        "seq_idx,event_time,day_of_week,hour,car_count,bike_count,bus_count,truck_count,total_vehicles,traffic_situation",
    ),
    "traffic_events": (
        "event_id text, camera_id text, event_time timestamp, vehicle_class text, direction text, confidence double precision, counting_gate_id text, counting_mode text, schema_version integer, direction_dx double precision, direction_dy double precision",
        ["event_id", "camera_id", "event_timestamp", "vehicle_class", "direction", "confidence",
         "counting_gate_id", "counting_mode", "schema_version", "direction_dx", "direction_dy"],
        "silver/traffic_events_stream",
        "event_id,camera_id,event_time,vehicle_class,direction,confidence,counting_gate_id,counting_mode,schema_version,direction_dx,direction_dy",
    ),
    "traffic_predictions": (
        "seq_idx integer, observation_time timestamp, actual text, predicted text, is_correct integer",
        ["seq_idx", "event_timestamp", "next_traffic_situation", "predicted_next_situation", "is_correct"],
        "gold/ml_predictions_test",
        "seq_idx,observation_time,actual,predicted,is_correct",
    ),
}


def publish_snapshot(snapshot, model_values, started):
    """Remplace les données par MVCC dans une transaction courte.

    DELETE laisse les lecteurs consulter l'ancien instantané pendant l'écriture.
    Le verrou transactionnel sérialise les publications concurrentes.
    """
    counts = {table: len(rows) for table, rows in snapshot.items()}
    with psycopg2.connect(os.environ["SMARTTRAFFIC_DB_DSN"]) as conn:
        with conn.cursor() as cursor:
            cursor.execute("SELECT pg_advisory_xact_lock(%s)", (48273106,))
            cursor.execute("""ALTER TABLE traffic_events
                ADD COLUMN IF NOT EXISTS counting_gate_id text,
                ADD COLUMN IF NOT EXISTS counting_mode text,
                ADD COLUMN IF NOT EXISTS schema_version integer,
                ADD COLUMN IF NOT EXISTS direction_dx double precision,
                ADD COLUMN IF NOT EXISTS direction_dy double precision""")
            for table, rows in snapshot.items():
                sql_columns = TABLES[table][3]
                cursor.execute(f"DELETE FROM {table}")
                if rows:
                    execute_values(cursor, f"INSERT INTO {table} ({sql_columns}) VALUES %s", rows)
            cursor.execute("DELETE FROM model_metrics")
            if model_values:
                execute_values(cursor, """INSERT INTO model_metrics
                    (model,accuracy,f1_macro,f1_weighted,f1_high,f1_heavy) VALUES %s""", model_values)
            cursor.execute("""INSERT INTO pipeline_publications
                (history_rows,event_rows,prediction_rows,duration_seconds) VALUES (%s,%s,%s,%s)""",
                (counts["traffic_history"], counts["traffic_events"],
                 counts["traffic_predictions"], round(time.monotonic() - started, 2)))
    return counts


def event_projection(df):
    from pyspark.sql import functions as F
    for name, dtype in (("counting_gate_id", "string"), ("counting_mode", "string"),
                        ("schema_version", "int")):
        if name not in df.columns:
            df = df.withColumn(name, F.lit(None).cast(dtype))
    for axis in ("dx", "dy"):
        value = F.col("direction_vector." + axis) if "direction_vector" in df.columns else F.lit(None).cast("double")
        df = df.withColumn("direction_" + axis, value)
    return df


def main():
    started = time.monotonic()
    spark = get_spark_session("SmartTraffic-DashboardPublication")
    try:
        # Lire Delta avant d'ouvrir la transaction PostgreSQL.
        snapshot = {}
        for table, (_, columns, path, _) in TABLES.items():
            delta_path = LAKEHOUSE_DIR / path
            if (delta_path / "_delta_log").exists():
                df = spark.read.format("delta").load(str(delta_path))
                if table == "traffic_events":
                    df = event_projection(df)
                snapshot[table] = [tuple(row) for row in df.select(*columns).toLocalIterator()]
            elif table == "traffic_events":
                snapshot[table] = []
            else:
                raise FileNotFoundError(f"Table Delta absente : {delta_path}")
        report = json.loads((LAKEHOUSE_DIR / "gold/ml_reports/training_metrics.json").read_text(encoding="utf-8"))
        model_values = [
            (name, m["accuracy"], m["f1_macro"], m["f1_weighted"],
             m["per_class_f1"].get("high", 0), m["per_class_f1"].get("heavy", 0))
            for name, m in report["models"].items()
        ]
        counts = publish_snapshot(snapshot, model_values, started)
        print(f"Instantané publié : {counts}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
