"""
Analyse descriptive du trafic routier avec Apache Spark SQL (Phase 5.1).

Interroge directement les tables Delta Lake Silver et Gold pour produire
5 analyses métier clés et sauvegarder un rapport JSON réutilisable en BI
et pour la soutenance.
"""

from __future__ import annotations

import json
from pathlib import Path

from spark_jobs.spark_utils import LAKEHOUSE_DIR, get_spark_session


def _df_to_records(df) -> list[dict]:
    return [row.asDict(recursive=True) for row in df.collect()]


def main() -> None:
    spark = get_spark_session("SmartTrafficAI-SparkSQLAnalysis")

    silver_hist_path = LAKEHOUSE_DIR / "silver" / "traffic_historical"
    gold_hourly_path = LAKEHOUSE_DIR / "gold" / "traffic_hourly_summary"
    gold_stream_path = LAKEHOUSE_DIR / "gold" / "traffic_stream_kpis"
    report_path = LAKEHOUSE_DIR / "gold" / "sql_reports" / "summary_report.json"

    # Enregistrement des tables Delta comme vues SQL temporaires
    spark.read.format("delta").load(str(silver_hist_path)).createOrReplaceTempView(
        "silver_traffic"
    )
    spark.read.format("delta").load(str(gold_hourly_path)).createOrReplaceTempView(
        "gold_hourly"
    )

    stream_available = (gold_stream_path / "_delta_log").exists()
    if stream_available:
        spark.read.format("delta").load(str(gold_stream_path)).createOrReplaceTempView(
            "gold_stream_kpis"
        )

    # 1. Répartition des niveaux de congestion
    q_distribution = spark.sql(
        """
        SELECT
            traffic_situation,
            COUNT(*) AS nb_intervals_15min,
            ROUND(100.0 * COUNT(*) / SUM(COUNT(*)) OVER (), 2) AS pct,
            ROUND(AVG(total_vehicles), 2) AS avg_total,
            MIN(total_vehicles) AS min_total,
            MAX(total_vehicles) AS max_total
        FROM silver_traffic
        GROUP BY traffic_situation
        ORDER BY nb_intervals_15min DESC
        """
    )
    print("=== 1. Répartition des niveaux de congestion ===")
    q_distribution.show(truncate=False)

    # 2. Top 10 des heures les plus congestionnées (high + heavy)
    q_peak_hours = spark.sql(
        """
        SELECT
            hour,
            ROUND(AVG(avg_total), 2) AS avg_vehicles,
            MAX(max_total) AS peak_vehicles,
            ROUND(AVG(congestion_pct), 2) AS avg_congestion_pct
        FROM gold_hourly
        GROUP BY hour
        ORDER BY avg_congestion_pct DESC, avg_vehicles DESC
        LIMIT 10
        """
    )
    print("=== 2. Top 10 des heures les plus congestionnées ===")
    q_peak_hours.show(truncate=False)

    # 3. Comparaison semaine vs week-end
    q_weekend = spark.sql(
        """
        SELECT
            CASE WHEN is_weekend = 1 THEN 'Week-end' ELSE 'Semaine' END AS period_type,
            COUNT(*) AS nb_intervals,
            ROUND(AVG(total_vehicles), 2) AS avg_total,
            ROUND(100.0 * AVG(CASE WHEN traffic_situation IN ('high', 'heavy') THEN 1.0 ELSE 0.0 END), 2) AS congestion_pct,
            ROUND(AVG(car_count), 2) AS avg_cars,
            ROUND(AVG(truck_count), 2) AS avg_trucks
        FROM silver_traffic
        GROUP BY is_weekend
        ORDER BY is_weekend
        """
    )
    print("=== 3. Comparaison semaine vs week-end ===")
    q_weekend.show(truncate=False)

    # 4. Composition du trafic (% par catégorie) selon le niveau de congestion
    q_composition = spark.sql(
        """
        SELECT
            traffic_situation,
            ROUND(100.0 * SUM(car_count) / SUM(total_vehicles), 2) AS car_pct,
            ROUND(100.0 * SUM(bike_count) / SUM(total_vehicles), 2) AS bike_pct,
            ROUND(100.0 * SUM(bus_count) / SUM(total_vehicles), 2) AS bus_pct,
            ROUND(100.0 * SUM(truck_count) / SUM(total_vehicles), 2) AS truck_pct
        FROM silver_traffic
        GROUP BY traffic_situation
        ORDER BY CASE traffic_situation
            WHEN 'low' THEN 1
            WHEN 'normal' THEN 2
            WHEN 'high' THEN 3
            WHEN 'heavy' THEN 4
        END
        """
    )
    print("=== 4. Composition du trafic par niveau de congestion ===")
    q_composition.show(truncate=False)

    # 5. Synthèse Speed Layer (détections temps réel YOLO + Kafka)
    stream_records = []
    if stream_available:
        q_stream = spark.sql(
            """
            SELECT
                camera_id,
                vehicle_class,
                SUM(vehicle_count) AS total_detected,
                ROUND(AVG(avg_confidence), 3) AS mean_confidence
            FROM gold_stream_kpis
            GROUP BY camera_id, vehicle_class
            ORDER BY camera_id, total_detected DESC
            """
        )
        print("=== 5. Synthèse Speed Layer (flux Kafka dédupliqué) ===")
        q_stream.show(truncate=False)
        stream_records = _df_to_records(q_stream)

    report = {
        "congestion_distribution": _df_to_records(q_distribution),
        "top_10_peak_hours": _df_to_records(q_peak_hours),
        "weekday_vs_weekend": _df_to_records(q_weekend),
        "composition_by_situation": _df_to_records(q_composition),
        "stream_kpis_summary": stream_records,
    }

    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(
        json.dumps(report, indent=2, ensure_ascii=False, default=float),
        encoding="utf-8",
    )
    print(f"\nRapport Spark SQL sauvegardé : {report_path}")

    spark.stop()


if __name__ == "__main__":
    main()
