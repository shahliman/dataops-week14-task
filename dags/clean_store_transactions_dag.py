import pendulum
from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator

REPO_URL = "https://github.com/shahliman/dataops-week14-task.git"

with DAG(
    dag_id="clean_store_transactions",
    start_date=pendulum.datetime(2026, 1, 1, tz="Europe/Istanbul"),
    schedule=None,
    catchup=False,
    tags=["dataops", "rustfs", "postgres"],
) as dag:
    run_cleaning_on_spark_client = SSHOperator(
        task_id="run_cleaning_on_spark_client",
        ssh_conn_id="ssh_conn",
        command=(
            "mkdir -p /dataops && "
            "if [ ! -d /dataops/repo/.git ]; then "
            f"  git clone -b main {REPO_URL} /dataops/repo; "
            "else "
            "  cd /dataops/repo && git fetch origin main && git checkout main && git pull origin main; "
            "fi && "
            "cd /dataops/repo && "
            "RUSTFS_ENDPOINT=http://rustfs:9000 "
            "PG_URL=postgresql+psycopg2://airflow:airflow@postgres:5432/traindb "
            "python scripts/clean_transactions.py"
        ),
        cmd_timeout=300,
    )

