"""Scheduled batch pipeline for the Olist local lakehouse."""

from datetime import datetime

from airflow import DAG
from airflow.providers.standard.operators.bash import BashOperator
from callbacks import task_failure_alert

DEFAULT_ARGS = {"owner": "olist", "retries": 1, "on_failure_callback": task_failure_alert}

with DAG(
    dag_id="olist_lakehouse_daily",
    description="Olist CSV -> MinIO Bronze -> Silver -> dbt Gold -> Iceberg",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["olist", "lakehouse", "batch"],
) as dag:
    upload_bronze = BashOperator(
        task_id="upload_bronze_to_minio",
        bash_command="python /opt/airflow/scripts/02_publish_minio.py --layer bronze",
    )

    build_silver = BashOperator(
        task_id="audit_and_build_silver",
        bash_command="python /opt/airflow/scripts/01_build_silver.py",
    )

    upload_silver = BashOperator(
        task_id="upload_silver_to_minio",
        bash_command="python /opt/airflow/scripts/02_publish_minio.py --layer silver",
    )

    dbt_build = BashOperator(
        task_id="build_and_test_gold_with_dbt",
        bash_command=(
            "cd /opt/airflow/dbt && "
            "DUCKDB_PATH=/opt/airflow/artifacts/olist.duckdb "
            "SILVER_PATH=/opt/airflow/artifacts/silver "
            "dbt build --profiles-dir ."
        ),
    )

    validate_gold = BashOperator(
        task_id="validate_gold",
        bash_command="python /opt/airflow/scripts/04_validate_gold.py",
    )

    upload_gold = BashOperator(
        task_id="upload_gold_to_minio",
        bash_command="python /opt/airflow/scripts/02_publish_minio.py --layer gold",
    )

    publish_iceberg = BashOperator(
        task_id="publish_medallion_tables_to_iceberg",
        bash_command="python /opt/airflow/scripts/03_publish_iceberg.py",
    )

    monitoring = BashOperator(
        task_id="record_monitoring_metrics",
        bash_command="python /opt/airflow/scripts/05_monitoring.py",
    )

    upload_bronze >> build_silver >> upload_silver >> dbt_build >> validate_gold >> upload_gold >> publish_iceberg >> monitoring
