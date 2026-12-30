"""
Pipeline Lakehouse Delta Lake — Couches Bronze (Batch), Silver et Gold.

Implémente les deux voies de l'architecture Lambda :
1. Batch Layer (historique `TrafficTwoMonth.csv`) :
   - Bronze : `bronze/traffic_historical_raw` (données brutes + traçabilité)
   - Silver : `silver/traffic_historical` (nettoyage, validation métier,
              horodatage chronologique reconstruit, variables temporelles)
   - Gold   : `gold/traffic_15min_features` (features temporelles + lags +
              cible `next_traffic_situation` à t+15 min pour Spark MLlib)
   - Gold   : `gold/traffic_hourly_summary` (agrégats horaires pour Spark SQL & BI)

2. Speed Layer (flux Kafka déjà ingéré en Bronze) :
   - Silver : `silver/traffic_events_stream` (déduplication sur `event_id` et validation)
   - Gold   : `gold/traffic_stream_kpis` (KPI par caméra, classe et direction)
"""

from __future__ import annotations

import argparse
from pathlib import Path

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType

from spark_jobs.spark_utils import (
    HISTORICAL_DIR,
    LAKEHOUSE_DIR,
    get_spark_session,
)
from spark_jobs.directions import VALID_DIRECTIONS

DAY_ORDER = {
    "Monday": 1,
    "Tuesday": 2,
    "Wednesday": 3,
    "Thursday": 4,
    "Friday": 5,
    "Saturday": 6,
    "Sunday": 7,
}

VALID_SITUATIONS = ["low", "normal", "high", "heavy"]
VALID_CLASSES = ["car", "motorcycle", "bus", "truck"]


def _delta_exists(path: Path) -> bool:
    return (path / "_delta_log").exists()


def build_historical_bronze(spark: SparkSession, csv_path: Path, bronze_path: Path) -> int:
    """Charge le CSV historique brut en couche Bronze Delta Lake."""
    raw_df = (
        spark.read.option("header", True)
        .option("inferSchema", False)
        .csv(str(csv_path))
    )
    # Delta Lake / Parquet interdit les espaces dans les noms de colonnes.
    for col_name in raw_df.columns:
        clean_name = col_name.strip().replace(" ", "_")
        if clean_name != col_name:
            raw_df = raw_df.withColumnRenamed(col_name, clean_name)

    raw_df = (
        raw_df.withColumn("file_row_id", F.monotonically_increasing_id())
        .withColumn("source_file", F.lit(csv_path.name))
        .withColumn("ingested_at", F.current_timestamp())
    )

    (
        raw_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(bronze_path))
    )
    return spark.read.format("delta").load(str(bronze_path)).count()


def build_historical_silver(spark: SparkSession, bronze_path: Path, silver_path: Path) -> int:
    """Nettoie, valide et enrichit temporellement les données historiques."""
    bronze_df = spark.read.format("delta").load(str(bronze_path))

    order_window = Window.orderBy("file_row_id")
    day_mapping_expr = F.create_map(
        *[x for k, v in DAY_ORDER.items() for x in (F.lit(k), F.lit(v))]
    )

    # Le CSV ne contient que le numéro du jour du mois (ex: '10') sans mois ni année.
    # On reconstruit donc un horodatage monotone par pas de 15 minutes à partir d'un
    # mardi 10 de référence (2023-10-10 00:00:00) pour calculer lags et lead(1) sans ambiguïté.
    parsed_time = F.to_timestamp(F.trim(F.col("Time")), "h:mm:ss a")

    silver_df = (
        bronze_df.withColumn("seq_idx", (F.row_number().over(order_window) - 1))
        .select(
            "seq_idx",
            (
                F.to_timestamp(F.lit("2023-10-10 00:00:00"))
                + F.expr("INTERVAL 15 MINUTES") * F.col("seq_idx")
            ).alias("event_timestamp"),
            F.trim(F.col("Time")).alias("time_str"),
            F.col("Date").cast(IntegerType()).alias("day_of_month"),
            F.trim(F.col("Day_of_the_week")).alias("day_of_week"),
            day_mapping_expr[F.trim(F.col("Day_of_the_week"))].alias("day_of_week_num"),
            F.hour(parsed_time).alias("hour"),
            F.minute(parsed_time).alias("minute"),
            F.col("CarCount").cast(IntegerType()).alias("car_count"),
            F.col("BikeCount").cast(IntegerType()).alias("bike_count"),
            F.col("BusCount").cast(IntegerType()).alias("bus_count"),
            F.col("TruckCount").cast(IntegerType()).alias("truck_count"),
            F.col("Total").cast(IntegerType()).alias("total_vehicles"),
            F.lower(F.trim(F.col("Traffic_Situation"))).alias("traffic_situation"),
            "source_file",
            "ingested_at",
        )
        .withColumn("is_weekend", F.when(F.col("day_of_week_num").isin(6, 7), 1).otherwise(0))
        # Contrôles qualité métier
        .filter(F.col("event_timestamp").isNotNull())
        .filter(F.col("hour").isNotNull() & F.col("minute").isNotNull())
        .filter(
            (F.col("car_count") >= 0)
            & (F.col("bike_count") >= 0)
            & (F.col("bus_count") >= 0)
            & (F.col("truck_count") >= 0)
            & (F.col("total_vehicles") >= 0)
        )
        .filter(
            F.col("total_vehicles")
            == (
                F.col("car_count")
                + F.col("bike_count")
                + F.col("bus_count")
                + F.col("truck_count")
            )
        )
        .filter(F.col("traffic_situation").isin(VALID_SITUATIONS))
        .withColumn("processed_at", F.current_timestamp())
    )

    (
        silver_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(silver_path))
    )
    return spark.read.format("delta").load(str(silver_path)).count()


def build_historical_gold(
    spark: SparkSession,
    silver_path: Path,
    features_path: Path,
    hourly_path: Path,
) -> tuple[int, int]:
    """Construit les tables Gold pour Spark MLlib (+15 min) et la BI (Spark SQL/Superset)."""
    silver_df = spark.read.format("delta").load(str(silver_path))

    # Fenêtre chronologique stricte pour prédiction à t + 15 min (zéro data leakage)
    w_time = Window.orderBy("seq_idx")
    w_rolling_4 = Window.orderBy("seq_idx").rowsBetween(-3, 0)

    features_df = (
        silver_df.withColumn("lag_1_total", F.lag("total_vehicles", 1).over(w_time))
        .withColumn("lag_2_total", F.lag("total_vehicles", 2).over(w_time))
        .withColumn("lag_4_total", F.lag("total_vehicles", 4).over(w_time))
        .withColumn("avg_total_last_4", F.round(F.avg("total_vehicles").over(w_rolling_4), 2))
        .withColumn(
            "car_ratio",
            F.when(
                F.col("total_vehicles") > 0,
                F.round(F.col("car_count") / F.col("total_vehicles"), 4),
            ).otherwise(0.0),
        )
        .withColumn(
            "heavy_ratio",
            F.when(
                F.col("total_vehicles") > 0,
                F.round(
                    (F.col("bus_count") + F.col("truck_count")) / F.col("total_vehicles"),
                    4,
                ),
            ).otherwise(0.0),
        )
        # Cibles à t + 15 minutes
        .withColumn("next_traffic_situation", F.lead("traffic_situation", 1).over(w_time))
        .withColumn("next_total_vehicles", F.lead("total_vehicles", 1).over(w_time))
        .filter(
            F.col("lag_4_total").isNotNull() & F.col("next_traffic_situation").isNotNull()
        )
        .select(
            "seq_idx",
            "event_timestamp",
            "day_of_week",
            "day_of_week_num",
            "is_weekend",
            "hour",
            "minute",
            "car_count",
            "bike_count",
            "bus_count",
            "truck_count",
            "total_vehicles",
            "traffic_situation",
            "lag_1_total",
            "lag_2_total",
            "lag_4_total",
            "avg_total_last_4",
            "car_ratio",
            "heavy_ratio",
            "next_total_vehicles",
            "next_traffic_situation",
        )
    )

    (
        features_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(features_path))
    )

    hourly_df = (
        silver_df.groupBy("hour", "day_of_week", "day_of_week_num")
        .agg(
            F.round(F.avg("total_vehicles"), 2).alias("avg_total"),
            F.max("total_vehicles").alias("max_total"),
            F.round(F.avg("car_count"), 2).alias("avg_cars"),
            F.round(F.avg("bike_count"), 2).alias("avg_bikes"),
            F.round(F.avg("bus_count"), 2).alias("avg_buses"),
            F.round(F.avg("truck_count"), 2).alias("avg_trucks"),
            F.round(
                100.0
                * F.avg(
                    F.when(F.col("traffic_situation").isin("high", "heavy"), 1.0).otherwise(0.0)
                ),
                2,
            ).alias("congestion_pct"),
            F.count("*").alias("sample_count"),
        )
        .orderBy("day_of_week_num", "hour")
    )

    (
        hourly_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(hourly_path))
    )

    return (
        spark.read.format("delta").load(str(features_path)).count(),
        spark.read.format("delta").load(str(hourly_path)).count(),
    )


def build_stream_silver_and_gold(
    spark: SparkSession,
    bronze_stream_path: Path,
    silver_stream_path: Path,
    gold_stream_path: Path,
) -> tuple[int, int, int]:
    """Déduplique le flux streaming Bronze -> Silver puis agrège les KPI en Gold."""
    if not _delta_exists(bronze_stream_path):
        print(f"Flux Bronze absent ({bronze_stream_path}), étape streaming ignorée.")
        return 0, 0, 0

    bronze_df = spark.read.format("delta").load(str(bronze_stream_path))
    for name, dtype in (("counting_gate_id", "string"), ("counting_mode", "string"),
                        ("schema_version", "int"), ("direction_vector", "struct<dx:double,dy:double>")):
        if name not in bronze_df.columns:
            bronze_df = bronze_df.withColumn(name, F.lit(None).cast(dtype))
    bronze_count = bronze_df.count()

    dedup_window = Window.partitionBy("event_id").orderBy(F.col("kafka_offset").desc())

    silver_stream_df = (
        bronze_df.filter(F.col("event_id").isNotNull())
        .withColumn("rn", F.row_number().over(dedup_window))
        .filter(F.col("rn") == 1)
        .drop("rn")
        .filter(F.col("vehicle_class").isin(VALID_CLASSES))
        .filter(F.col("direction").isin(VALID_DIRECTIONS))
        .filter((F.col("confidence") >= 0.0) & (F.col("confidence") <= 1.0))
        .withColumn("event_timestamp", F.to_timestamp(F.col("timestamp_utc")))
        .select(
            "event_id",
            "camera_id",
            "video_source",
            "frame_index",
            "video_time_sec",
            "event_timestamp",
            "track_id",
            "vehicle_class",
            "confidence",
            "direction",
            "counting_gate_id",
            "counting_mode",
            "schema_version",
            "direction_vector",
            "kafka_partition",
            "kafka_offset",
            "ingested_at",
        )
        .withColumn("processed_at", F.current_timestamp())
    )

    (
        silver_stream_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(silver_stream_path))
    )

    silver_clean = spark.read.format("delta").load(str(silver_stream_path))
    silver_count = silver_clean.count()

    gold_stream_df = (
        silver_clean.groupBy("camera_id", "vehicle_class", "direction")
        .agg(
            F.count("*").alias("vehicle_count"),
            F.round(F.avg("confidence"), 3).alias("avg_confidence"),
            F.max("event_timestamp").alias("last_seen_at"),
        )
        .orderBy("camera_id", "vehicle_class", "direction")
    )

    (
        gold_stream_df.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(gold_stream_path))
    )

    gold_count = spark.read.format("delta").load(str(gold_stream_path)).count()
    return bronze_count, silver_count, gold_count


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="SmartTraffic AI - Construction des couches Delta Lake (Bronze/Silver/Gold)"
    )
    parser.add_argument(
        "--csv",
        default=str(HISTORICAL_DIR / "TrafficTwoMonth.csv"),
        help="Chemin du dataset historique CSV principal.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    csv_path = Path(args.csv)
    if not csv_path.exists():
        raise FileNotFoundError(f"Dataset historique introuvable : {csv_path}")

    bronze_hist = LAKEHOUSE_DIR / "bronze" / "traffic_historical_raw"
    silver_hist = LAKEHOUSE_DIR / "silver" / "traffic_historical"
    gold_features = LAKEHOUSE_DIR / "gold" / "traffic_15min_features"
    gold_hourly = LAKEHOUSE_DIR / "gold" / "traffic_hourly_summary"

    bronze_stream = LAKEHOUSE_DIR / "bronze" / "traffic_events_stream"
    silver_stream = LAKEHOUSE_DIR / "silver" / "traffic_events_stream"
    gold_stream = LAKEHOUSE_DIR / "gold" / "traffic_stream_kpis"

    spark = get_spark_session("SmartTrafficAI-BuildMedallion")

    print("=== 1. Batch Layer (historique) ===")
    b_hist = build_historical_bronze(spark, csv_path, bronze_hist)
    s_hist = build_historical_silver(spark, bronze_hist, silver_hist)
    g_feat, g_hour = build_historical_gold(spark, silver_hist, gold_features, gold_hourly)
    print(f"Bronze traffic_historical_raw  : {b_hist} lignes")
    print(f"Silver traffic_historical      : {s_hist} lignes")
    print(f"Gold   traffic_15min_features  : {g_feat} lignes")
    print(f"Gold   traffic_hourly_summary  : {g_hour} lignes")

    print("\n=== 2. Speed Layer (streaming Kafka dédupliqué) ===")
    b_str, s_str, g_str = build_stream_silver_and_gold(
        spark, bronze_stream, silver_stream, gold_stream
    )
    print(f"Bronze traffic_events_stream   : {b_str} lignes brutes")
    print(f"Silver traffic_events_stream   : {s_str} lignes uniques (dédupliquées)")
    print(f"Gold   traffic_stream_kpis     : {g_str} agrégats")

    if g_str > 0:
        print("\n--- Aperçu Gold Streaming KPIs ---")
        spark.read.format("delta").load(str(gold_stream)).show(truncate=False)

    print("--- Aperçu Gold 15min Features (cible t + 15 min) ---")
    spark.read.format("delta").load(str(gold_features)).select(
        "seq_idx",
        "event_timestamp",
        "total_vehicles",
        "lag_1_total",
        "avg_total_last_4",
        "traffic_situation",
        "next_traffic_situation",
    ).show(5, truncate=False)

    spark.stop()


if __name__ == "__main__":
    main()
