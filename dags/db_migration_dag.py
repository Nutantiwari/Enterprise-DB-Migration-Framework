from datetime import datetime, timedelta
import sys
from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.append("/opt/airflow/scripts")
from migrate_and_reconcile import run_migration, run_reconciliation

default_args = {
    "owner": "nutan",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="mysql_to_postgres_migration_dag",
    default_args=default_args,
    start_date=datetime(2026, 12, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["migration", "reconciliation", "mysql", "postgresql"],
) as dag:

    full_load_task = PythonOperator(
        task_id="full_load_migration",
        python_callable=run_migration,
        op_kwargs={"mode": "full"},
    )

    reconcile_task = PythonOperator(
        task_id="reconcile_and_audit",
        python_callable=run_reconciliation,
        op_kwargs={"mode": "full"},
    )

    full_load_task >> reconcile_task
