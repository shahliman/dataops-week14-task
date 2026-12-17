from datetime import datetime
from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator

with DAG(
    dag_id="clean_store_transactions",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    tags=["dataops", "rustfs", "postgres"],
) as dag:
    run_cleaning_on_spark_client = SSHOperator(
        task_id="run_cleaning_on_spark_client",
        ssh_conn_id="ssh_conn",
        command=(
            "cd /dataops/repo && git checkout main && git pull origin main && "
            "RUSTFS_ENDPOINT=http://rustfs:9000 "
            "PG_URL=postgresql+psycopg2://airflow:airflow@postgres:5432/traindb "
            "python scripts/clean_transactions.py"
        ),
        cmd_timeout=300,
    )

