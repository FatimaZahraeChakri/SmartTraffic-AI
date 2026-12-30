"""
Entraînement et évaluation Spark MLlib — Prédiction de congestion à +15 min (Phase 5.3).

Objectif :
À partir des observations à l'instant t (comptages par catégorie, historique passé
t-15 / t-30 / t-60 min, moyenne mobile 1 h, ratios, heure/jour et état courant),
prédire `next_traffic_situation` à t + 15 minutes (`low`, `normal`, `high`, `heavy`).

Bonnes pratiques implémentées :
- Split chronologique strict (80 % passé -> 20 % futur) pour éviter toute fuite temporelle.
- Pondération inverse des classes (`class_weight`) calculée UNIQUEMENT sur le train
  pour corriger le déséquilibre (`high` ~ 6 % vs `normal` ~ 61 %).
- Comparaison de 3 algorithmes multiclasses Spark MLlib :
  1. LogisticRegression (baseline linéaire)
  2. DecisionTreeClassifier (arbre interprétable)
  3. RandomForestClassifier (forêt aléatoire robuste)
  (Note : GBTClassifier de Spark MLlib ne supporte que le binaire nativement.)
- Évaluation par Accuracy, F1 pondéré, F1 macro, matrice de confusion et
  importances des variables.
"""

from __future__ import annotations

import json
import os
from pathlib import Path

from pyspark.ml import Pipeline
from pyspark.ml.classification import (
    DecisionTreeClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.feature import StringIndexer, VectorAssembler
from pyspark.sql import functions as F

from spark_jobs.spark_utils import LAKEHOUSE_DIR, get_spark_session

NUMERIC_FEATURES = [
    "day_of_week_num",
    "is_weekend",
    "hour",
    "minute",
    "car_count",
    "bike_count",
    "bus_count",
    "truck_count",
    "total_vehicles",
    "lag_1_total",
    "lag_2_total",
    "lag_4_total",
    "avg_total_last_4",
    "car_ratio",
    "heavy_ratio",
]

FEATURE_COLS = NUMERIC_FEATURES + ["current_situation_idx"]


def compute_macro_f1(predictions, label_col: str = "label", pred_col: str = "prediction", class_count: int = 0) -> dict:
    """Calcule le F1 par classe et le F1 macro à partir des prédictions Spark."""
    rows = predictions.groupBy(label_col, pred_col).count().collect()
    classes = sorted(set(range(class_count)) | {int(r[label_col]) for r in rows} | {int(r[pred_col]) for r in rows})
    matrix = {(c_true, c_pred): 0 for c_true in classes for c_pred in classes}
    for r in rows:
        matrix[(int(r[label_col]), int(r[pred_col]))] = int(r["count"])

    per_class_f1 = {}
    for c in classes:
        tp = matrix[(c, c)]
        fp = sum(matrix[(t, c)] for t in classes if t != c)
        fn = sum(matrix[(c, p)] for p in classes if p != c)
        denom = 2 * tp + fp + fn
        f1 = (2 * tp / denom) if denom > 0 else 0.0
        per_class_f1[c] = round(f1, 4)

    macro_f1 = sum(per_class_f1.values()) / len(classes) if classes else 0.0
    return {
        "macro_f1": round(macro_f1, 4),
        "per_class_f1": per_class_f1,
        "confusion_matrix": [
            [matrix[(c_true, c_pred)] for c_pred in classes] for c_true in classes
        ],
        "classes": classes,
    }


def add_class_weights(train_df, label_col: str = "label"):
    """Calcule des poids inversement proportionnels à la fréquence sur le train seul."""
    counts = train_df.groupBy(label_col).count().collect()
    total = sum(r["count"] for r in counts)
    num_classes = len(counts)
    weights = {
        float(r[label_col]): float(total / (num_classes * r["count"])) for r in counts
    }
    mapping_expr = F.create_map(
        *[x for k, v in weights.items() for x in (F.lit(k), F.lit(v))]
    )
    return train_df.withColumn("class_weight", mapping_expr[F.col(label_col)]), weights


def main() -> None:
    spark = get_spark_session("SmartTrafficAI-MLlibTraining")

    features_path = LAKEHOUSE_DIR / "gold" / "traffic_15min_features"
    model_dir = LAKEHOUSE_DIR / "gold" / "models" / "congestion_model_best"
    preds_delta_path = LAKEHOUSE_DIR / "gold" / "ml_predictions_test"
    report_path = LAKEHOUSE_DIR / "gold" / "ml_reports" / "training_metrics.json"

    df = spark.read.format("delta").load(str(features_path)).orderBy("seq_idx")
    total_rows = df.count()

    # Split chronologique strict : 80 % passé -> 20 % futur
    split_seq = int(df.agg(F.max("seq_idx")).collect()[0][0] * 0.80)
    raw_train = df.filter(F.col("seq_idx") <= split_seq)
    raw_test = df.filter(F.col("seq_idx") > split_seq)

    print(
        f"Dataset total : {total_rows} | Train (passé) : {raw_train.count()} | "
        f"Test (futur) : {raw_test.count()} | Seuil seq_idx={split_seq}"
    )

    # Indexation de la cible et de l'état courant apprise UNIQUEMENT sur train
    label_indexer = StringIndexer(
        inputCol="next_traffic_situation",
        outputCol="label",
        handleInvalid="keep",
    ).fit(raw_train)
    class_labels = list(label_indexer.labels)
    print(f"Mapping des classes (index -> label) : {dict(enumerate(class_labels))}")

    current_indexer = StringIndexer(
        inputCol="traffic_situation",
        outputCol="current_situation_idx",
        handleInvalid="keep",
    ).fit(raw_train)

    assembler = VectorAssembler(inputCols=FEATURE_COLS, outputCol="features")

    train_indexed = label_indexer.transform(raw_train)
    train_weighted, weight_map = add_class_weights(train_indexed, "label")
    print(f"Poids des classes (train) : { {class_labels[int(k)]: round(v, 3) for k, v in weight_map.items()} }")

    test_indexed = label_indexer.transform(raw_test)

    acc_eval = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="accuracy"
    )
    f1w_eval = MulticlassClassificationEvaluator(
        labelCol="label", predictionCol="prediction", metricName="f1"
    )

    models_to_compare = {
        "LogisticRegression": LogisticRegression(
            featuresCol="features",
            labelCol="label",
            weightCol="class_weight",
            maxIter=100,
            regParam=0.05,
        ),
        "DecisionTree": DecisionTreeClassifier(
            featuresCol="features",
            labelCol="label",
            weightCol="class_weight",
            maxDepth=8,
            seed=42,
        ),
        "RandomForestWeighted": RandomForestClassifier(
            featuresCol="features",
            labelCol="label",
            weightCol="class_weight",
            numTrees=100,
            maxDepth=10,
            seed=42,
        ),
        "RandomForestUnweighted": RandomForestClassifier(
            featuresCol="features",
            labelCol="label",
            numTrees=100,
            maxDepth=10,
            seed=42,
        ),
    }

    # Le suivi reste optionnel pour les entraînements locaux sans serveur MLflow.
    tracking_uri = os.getenv("MLFLOW_TRACKING_URI")
    if tracking_uri:
        import mlflow

        mlflow.set_tracking_uri(tracking_uri)
        mlflow.set_experiment(os.getenv("MLFLOW_EXPERIMENT_NAME", "SmartTraffic-Congestion"))

    results = {}
    best_name = None
    best_macro_f1 = -1.0
    best_pipeline_model = None
    best_preds = None

    for name, classifier in models_to_compare.items():
        pipeline = Pipeline(stages=[current_indexer, assembler, classifier])
        fitted_model = pipeline.fit(train_weighted)
        preds = fitted_model.transform(test_indexed)

        accuracy = float(acc_eval.evaluate(preds))
        weighted_f1 = float(f1w_eval.evaluate(preds))
        macro_stats = compute_macro_f1(preds, class_count=len(class_labels))

        results[name] = {
            "accuracy": round(accuracy, 4),
            "f1_weighted": round(weighted_f1, 4),
            "f1_macro": macro_stats["macro_f1"],
            "per_class_f1": {
                class_labels[idx]: score
                for idx, score in macro_stats["per_class_f1"].items()
                if idx < len(class_labels)
            },
            "confusion_matrix": macro_stats["confusion_matrix"],
        }

        print(
            f"\n[{name}] accuracy={accuracy:.4f} | f1_weighted={weighted_f1:.4f} | "
            f"f1_macro={macro_stats['macro_f1']:.4f}"
        )
        print(f"  F1 par classe : {results[name]['per_class_f1']}")

        if tracking_uri:
            with mlflow.start_run(run_name=name):
                mlflow.log_params({
                    "algorithm": type(classifier).__name__,
                    "class_weight": name != "RandomForestUnweighted",
                    "split_strategy": "chronological_80_20",
                    "split_seq_idx": split_seq,
                    "seed": 42 if name != "LogisticRegression" else "default",
                })
                mlflow.log_params({p.name: str(classifier.getOrDefault(p))
                                   for p in classifier.params
                                   if classifier.isDefined(p) and p.name in {
                                       "maxIter", "regParam", "maxDepth", "numTrees", "seed"
                                   }})
                mlflow.log_metrics({
                    "accuracy": accuracy,
                    "f1_weighted": weighted_f1,
                    "f1_macro": macro_stats["macro_f1"],
                    **{f"f1_{label}": score for label, score in results[name]["per_class_f1"].items()},
                })
                mlflow.log_dict(results[name], "evaluation.json")

        if macro_stats["macro_f1"] > best_macro_f1:
            best_macro_f1 = macro_stats["macro_f1"]
            best_name = name
            best_pipeline_model = fitted_model
            best_preds = preds

    print(f"\n=== Meilleur modèle (critère F1 macro) : {best_name} (F1 macro={best_macro_f1:.4f}) ===")
    print(f"Classes (ordre matrice) : {class_labels}")
    for idx, row in enumerate(results[best_name]["confusion_matrix"]):
        if idx < len(class_labels):
            print(f"  Réel {class_labels[idx]:<6s} -> {row}")

    # Importances des features si le modèle sélectionné est à base d'arbres
    feature_importances = {}
    clf_stage = best_pipeline_model.stages[-1]
    if hasattr(clf_stage, "featureImportances"):
        imp_values = clf_stage.featureImportances.toArray().tolist()
        ranked = sorted(
            zip(FEATURE_COLS, imp_values), key=lambda x: x[1], reverse=True
        )
        feature_importances = {col: round(float(val), 4) for col, val in ranked}
        print("\nTop 8 variables les plus importantes :")
        for col, val in ranked[:8]:
            print(f"  - {col:<24s}: {val:.4f}")

    # Sauvegarde du meilleur pipeline Spark MLlib
    model_dir.parent.mkdir(parents=True, exist_ok=True)
    best_pipeline_model.write().overwrite().save(str(model_dir))

    # Sauvegarde des prédictions sur le jeu de test en Delta Lake (pour BI/audit)
    idx_to_label_expr = F.create_map(
        *[x for i, lbl in enumerate(class_labels) for x in (F.lit(float(i)), F.lit(lbl))]
    )
    preds_to_save = best_preds.select(
        "seq_idx",
        "event_timestamp",
        "day_of_week",
        "hour",
        "minute",
        "total_vehicles",
        "traffic_situation",
        "next_traffic_situation",
        idx_to_label_expr[F.col("prediction")].alias("predicted_next_situation"),
        F.when(
            F.col("next_traffic_situation") == idx_to_label_expr[F.col("prediction")],
            1,
        )
        .otherwise(0)
        .alias("is_correct"),
    )
    (
        preds_to_save.write.format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(str(preds_delta_path))
    )

    report = {
        "target": "next_traffic_situation (t + 15 min)",
        "split_strategy": "chronological_80_20",
        "split_seq_idx": int(split_seq),
        "train_rows": int(raw_train.count()),
        "test_rows": int(raw_test.count()),
        "class_labels": class_labels,
        "best_model": best_name,
        "best_f1_macro": best_macro_f1,
        "models": results,
        "feature_importances": feature_importances,
        "model_path": str(model_dir),
    }
    report_path.parent.mkdir(parents=True, exist_ok=True)
    report_path.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")

    print(f"\nModèle sauvegardé        : {model_dir}")
    print(f"Prédictions Delta test   : {preds_delta_path}")
    print(f"Rapport métriques JSON   : {report_path}")

    spark.stop()


if __name__ == "__main__":
    main()
