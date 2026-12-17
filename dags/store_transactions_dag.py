from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.ssh.operators.ssh import SSHOperator

REPO_URL = "https://github.com/Oner-T/dataops-store-transactions.git"
APP_DIR = "/home/ssh_train/dataops-store-transactions"

default_args = {
    "owner": "dataops",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="store_transactions_etl_pipeline",
    default_args=default_args,
    description="RustFS kirli CSV verisini PySpark ile temizleyip PostgreSQL traindb'ye yukler",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # CI/CD tetikler; gunluk de istersen "@daily" yapabilirsin
    catchup=False,
    tags=["dataops", "rustfs", "pyspark", "postgresql"],
) as dag:

    sync_repo_on_spark_client = SSHOperator(
        task_id="sync_repo_on_spark_client",
        ssh_conn_id="ssh_spark_client",
        command=f"""
        set -e
        if [ -d "{APP_DIR}/.git" ]; then
            cd "{APP_DIR}"
            git fetch origin main
            git reset --hard origin/main
        else
            git clone --branch main --single-branch "{REPO_URL}" "{APP_DIR}"
        fi
        """,
        cmd_timeout=180,
    )

    run_cleaning_job = SSHOperator(
        task_id="run_cleaning_job",
        ssh_conn_id="ssh_spark_client",
        command=f"""
        set -e
        export JAVA_HOME=/usr/lib/jvm/java-21-openjdk-arm64
        export SPARK_HOME=/opt/spark
        export PATH="$SPARK_HOME/bin:/usr/local/bin:$PATH"
        export PYSPARK_PYTHON=/usr/local/bin/python3
        export PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3

        export RUSTFS_ENDPOINT='http://rustfs:9000'
        export RUSTFS_ACCESS_KEY='{{{{ var.value.rustfs_access_key }}}}'
        export RUSTFS_SECRET_KEY='{{{{ var.value.rustfs_secret_key }}}}'
        export PG_HOST='postgresql'
        export PG_PORT='5432'
        export PG_DB='traindb'
        export PG_USER='{{{{ var.value.pg_user }}}}'
        export PG_PASSWORD='{{{{ var.value.pg_password }}}}'

        cd "{APP_DIR}"
        spark-submit --master local[*] scripts/clean_store_transactions.py
        """,
        cmd_timeout=600,
    )

    sync_repo_on_spark_client >> run_cleaning_job