from datetime import timedelta
from pathlib import Path

import pendulum

from airflow.sdk import DAG, task
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator


# Connection configuration
S3_CONN_ID = "s3_conn"
SSH_CONN_ID = "spark_ssh"

# Source dataset
S3_BUCKET = "dataops-bronze"
S3_OBJECT = "raw/dirty_store_transactions.csv"

# Application paths
APPLICATION_NAME = "clean_data_transactions.py"
REMOTE_APP_PATH = f"/dataops/{APPLICATION_NAME}"


default_args = {
    "owner": "dataops",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
}


with DAG(
    dag_id="dataops_pipeline",
    description="DataOps ETL pipeline from RustFS to PostgreSQL",
    default_args=default_args,
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Amsterdam"),
    schedule="@daily",
    catchup=False,
    max_active_runs=1,
    tags=["dataops", "pyspark", "cicd", "rustfs", "postgresql"],
) as dag:

    @task
    def check_source_data():
        """Verify that the raw dataset exists in RustFS."""

        hook = S3Hook(aws_conn_id=S3_CONN_ID)

        exists = hook.check_for_key(
            key=S3_OBJECT,
            bucket_name=S3_BUCKET
        )

        if not exists:
            raise FileNotFoundError(
                f"Dataset not found: s3://{S3_BUCKET}/{S3_OBJECT}"
            )

        print(f"Dataset found: s3://{S3_BUCKET}/{S3_OBJECT}")


    @task
    def deploy_application():
        """Automatically deploy the PySpark application using SFTP."""

        repository_root = Path(__file__).resolve().parent.parent

        local_app_path = (
            repository_root
            / "dataops_demo"
            / APPLICATION_NAME
        )

        if not local_app_path.is_file():
            raise FileNotFoundError(
                f"Application not found: {local_app_path}"
            )

        print(f"Source application: {local_app_path}")

        hook = SSHHook(ssh_conn_id=SSH_CONN_ID)

        with hook.get_conn() as ssh_client:
            with ssh_client.open_sftp() as sftp:
                sftp.put(
                    str(local_app_path),
                    REMOTE_APP_PATH
                )

        print(f"Application deployed to: {REMOTE_APP_PATH}")


    execute_pyspark = SSHOperator(
        task_id="execute_pyspark",
        ssh_conn_id=SSH_CONN_ID,
        command=(
            "source /home/ssh_train/.dataops_env && "
            "python3 /dataops/clean_data_transactions.py"
        ),
        conn_timeout=30,
        cmd_timeout=600,
        get_pty=True,
        do_xcom_push=False,
    )

    check_source_data() >> deploy_application() >> execute_pyspark