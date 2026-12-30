"""Pipeline borné SmartTraffic. Déclenchement manuel depuis Airflow."""

from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


def job(task_id: str, module: str, args: str = "") -> BashOperator:
    return BashOperator(
        task_id=task_id,
        bash_command=f"cd /app && python -m {module} {args}",
        append_env=True,
        do_xcom_push=False,
    )


with DAG(
    dag_id="smarttraffic_phase6",
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["smarttraffic"],
) as dag:
    bronze = job("kafka_to_bronze", "spark_jobs.streaming.kafka_to_bronze", "--once")
    medallion = job("build_medallion", "spark_jobs.batch.build_medallion")
    quality = job("great_expectations", "quality.validate_lakehouse")
    sql = job("spark_sql_analysis", "spark_jobs.sql_analysis.traffic_sql_analysis")
    train = job("train_mllib_mlflow", "spark_jobs.ml.train_congestion_model")
    publish = job("publish_dashboard_data", "spark_jobs.monitoring.publish_dashboard_data")
    bronze >> medallion >> quality >> sql >> train >> publish
