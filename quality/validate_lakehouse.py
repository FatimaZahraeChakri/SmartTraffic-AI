"""
Contrôle qualité des données avec Great Expectations 1.x (Phase 5.2).

Lit les tables Delta Lake Silver et Gold via Apache Spark, exécute des suites
d'attentes (Expectation Suites) Great Expectations et produit un rapport JSON.

Tables vérifiées :
1. `silver/traffic_historical` (Batch Layer) :
   - Zéro valeur nulle sur les colonnes critiques.
   - Compteurs >= 0, `hour` dans [0, 23], `minute` dans {0, 15, 30, 45}.
   - `traffic_situation` dans {'low', 'normal', 'high', 'heavy'}.
   - Cohérence métier : `total_vehicles == car + bike + bus + truck`.
2. `silver/traffic_events_stream` (Speed Layer) :
   - Unicité de `event_id` (preuve de la déduplication Bronze -> Silver).
   - `vehicle_class` dans {'car', 'motorcycle', 'bus', 'truck'}.
   - `direction` dans {'northbound', 'southbound'}.
   - `confidence` dans [0.0, 1.0].
3. `gold/traffic_15min_features` (entrée Spark MLlib) :
   - Zéro valeur nulle sur les lags et la cible `next_traffic_situation`.
   - `next_traffic_situation` dans {'low', 'normal', 'high', 'heavy'}.

Le script retourne le code 1 si une attente échoue (prêt pour Apache Airflow).
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

import great_expectations as gx

from spark_jobs.spark_utils import LAKEHOUSE_DIR, get_spark_session
from spark_jobs.directions import VALID_DIRECTIONS


def _validate_dataframe(context, name: str, df, expectations: list) -> dict:
    """Exécute une suite Great Expectations sur un DataFrame pandas."""
    datasource = context.data_sources.add_pandas(f"ds_{name}")
    asset = datasource.add_dataframe_asset(f"asset_{name}")
    batch_def = asset.add_batch_definition_whole_dataframe(f"batch_{name}")
    batch = batch_def.get_batch(batch_parameters={"dataframe": df})

    suite = gx.ExpectationSuite(name=f"suite_{name}")
    for exp in expectations:
        suite.add_expectation(exp)
    context.suites.add(suite)

    validation = batch.validate(suite)
    details = []
    passed = 0
    for res in validation.results:
        ok = bool(res.success)
        if ok:
            passed += 1
        details.append(
            {
                "expectation_type": res.expectation_config.type,
                "kwargs": dict(res.expectation_config.kwargs),
                "success": ok,
                "result": {
                    k: v
                    for k, v in (res.result or {}).items()
                    if k in ("observed_value", "unexpected_count", "unexpected_percent")
                },
            }
        )

    return {
        "table": name,
        "row_count": int(len(df)),
        "success": bool(validation.success),
        "passed": passed,
        "total": len(details),
        "expectations": details,
    }


def main() -> None:
    spark = get_spark_session("SmartTrafficAI-GreatExpectations")
    context = gx.get_context(mode="ephemeral")
    ge_exp = gx.expectations

    reports = []

    # 1. Silver historique (Batch Layer)
    silver_hist_path = LAKEHOUSE_DIR / "silver" / "traffic_historical"
    silver_hist_sdf = spark.read.format("delta").load(str(silver_hist_path))
    silver_hist_df = silver_hist_sdf.select(
        "seq_idx",
        "hour",
        "minute",
        "day_of_week_num",
        "car_count",
        "bike_count",
        "bus_count",
        "truck_count",
        "total_vehicles",
        "traffic_situation",
    ).toPandas()
    silver_hist_df["sum_diff"] = (
        silver_hist_df["total_vehicles"]
        - (
            silver_hist_df["car_count"]
            + silver_hist_df["bike_count"]
            + silver_hist_df["bus_count"]
            + silver_hist_df["truck_count"]
        )
    )

    reports.append(
        _validate_dataframe(
            context,
            "silver_traffic_historical",
            silver_hist_df,
            [
                ge_exp.ExpectTableRowCountToBeBetween(min_value=1),
                ge_exp.ExpectColumnValuesToNotBeNull(column="total_vehicles"),
                ge_exp.ExpectColumnValuesToNotBeNull(column="traffic_situation"),
                ge_exp.ExpectColumnValuesToBeUnique(column="seq_idx"),
                ge_exp.ExpectColumnValuesToBeBetween(column="hour", min_value=0, max_value=23),
                ge_exp.ExpectColumnValuesToBeInSet(column="minute", value_set=[0, 15, 30, 45]),
                ge_exp.ExpectColumnValuesToBeBetween(column="car_count", min_value=0),
                ge_exp.ExpectColumnValuesToBeBetween(column="bike_count", min_value=0),
                ge_exp.ExpectColumnValuesToBeBetween(column="bus_count", min_value=0),
                ge_exp.ExpectColumnValuesToBeBetween(column="truck_count", min_value=0),
                ge_exp.ExpectColumnValuesToBeInSet(
                    column="traffic_situation",
                    value_set=["low", "normal", "high", "heavy"],
                ),
                ge_exp.ExpectColumnValuesToBeInSet(column="sum_diff", value_set=[0]),
            ],
        )
    )

    # 2. Silver streaming (Speed Layer dédupliqué)
    silver_stream_path = LAKEHOUSE_DIR / "silver" / "traffic_events_stream"
    if (silver_stream_path / "_delta_log").exists():
        silver_stream_df = (
            spark.read.format("delta")
            .load(str(silver_stream_path))
            .select("event_id", "camera_id", "vehicle_class", "direction", "confidence")
            .toPandas()
        )
        reports.append(
            _validate_dataframe(
                context,
                "silver_traffic_events_stream",
                silver_stream_df,
                [
                    ge_exp.ExpectTableRowCountToBeBetween(min_value=1),
                    ge_exp.ExpectColumnValuesToNotBeNull(column="event_id"),
                    ge_exp.ExpectColumnValuesToBeUnique(column="event_id"),
                    ge_exp.ExpectColumnValuesToBeInSet(
                        column="vehicle_class",
                        value_set=["car", "motorcycle", "bus", "truck"],
                    ),
                    ge_exp.ExpectColumnValuesToBeInSet(
                        column="direction", value_set=VALID_DIRECTIONS
                    ),
                    ge_exp.ExpectColumnValuesToBeBetween(
                        column="confidence", min_value=0.0, max_value=1.0
                    ),
                ],
            )
        )

    # 3. Gold features MLlib (+15 min)
    gold_feat_path = LAKEHOUSE_DIR / "gold" / "traffic_15min_features"
    gold_feat_df = (
        spark.read.format("delta")
        .load(str(gold_feat_path))
        .select(
            "seq_idx",
            "total_vehicles",
            "lag_1_total",
            "lag_2_total",
            "lag_4_total",
            "avg_total_last_4",
            "car_ratio",
            "heavy_ratio",
            "next_traffic_situation",
        )
        .toPandas()
    )
    reports.append(
        _validate_dataframe(
            context,
            "gold_traffic_15min_features",
            gold_feat_df,
            [
                ge_exp.ExpectTableRowCountToBeBetween(min_value=100),
                ge_exp.ExpectColumnValuesToBeUnique(column="seq_idx"),
                ge_exp.ExpectColumnValuesToNotBeNull(column="lag_1_total"),
                ge_exp.ExpectColumnValuesToNotBeNull(column="lag_4_total"),
                ge_exp.ExpectColumnValuesToNotBeNull(column="next_traffic_situation"),
                ge_exp.ExpectColumnValuesToBeInSet(
                    column="next_traffic_situation",
                    value_set=["low", "normal", "high", "heavy"],
                ),
                ge_exp.ExpectColumnValuesToBeBetween(
                    column="car_ratio", min_value=0.0, max_value=1.0
                ),
                ge_exp.ExpectColumnValuesToBeBetween(
                    column="heavy_ratio", min_value=0.0, max_value=1.0
                ),
            ],
        )
    )

    overall_success = all(r["success"] for r in reports)
    print("\n=== Résumé contrôle qualité (Great Expectations) ===")
    for r in reports:
        status = "PASS" if r["success"] else "FAIL"
        print(
            f"  [{status}] {r['table']} ({r['row_count']} lignes) : "
            f"{r['passed']}/{r['total']} attentes validées"
        )
        for e in r["expectations"]:
            if not e["success"]:
                print(f"    -> ÉCHEC : {e['expectation_type']} {e['kwargs']} | {e['result']}")

    report_path = LAKEHOUSE_DIR / "gold" / "quality_reports" / "ge_validation_report.json"
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(
        json.dumps(
            {"overall_success": overall_success, "suites": reports},
            indent=2,
            ensure_ascii=False,
        ),
        encoding="utf-8",
    )
    print(f"\nRapport Great Expectations sauvegardé : {report_path}")

    spark.stop()
    if not overall_success:
        sys.exit(1)


if __name__ == "__main__":
    main()
