
from pathlib import Path
import shlex

import pendulum

from airflow.sdk import DAG, Connection, task
from airflow.providers.ssh.hooks.ssh import SSHHook
from airflow.providers.ssh.operators.ssh import SSHOperator


@task
def deploy_application():
    source = (Path(__file__).resolve().parent.parent
        / "dataops_demo"
        / "clean_transactions.py"
    )

    target = "/home/ssh_train/clean_transactions.py"
    env_path = "/home/ssh_train/.etl_env"

    rustfs = Connection.get("rustfs_conn")
    postgres = Connection.get("traindb_conn")

    variables = {
        "AWS_ACCESS_KEY_ID": rustfs.login,
        "AWS_SECRET_ACCESS_KEY": rustfs.password,
        "POSTGRES_USER": postgres.login,
        "POSTGRES_PASSWORD": postgres.password
    }

    hook = SSHHook(ssh_conn_id="spark_ssh")

    with hook.get_conn() as ssh:
        with ssh.open_sftp() as sftp:

            # Automatically deploy the application
            sftp.put(str(source), target)
            sftp.chmod(target, 0o600)

            # Create a protected environment file
            with sftp.file(env_path, "w") as env_file:
                sftp.chmod(env_path, 0o600)

                for key, value in variables.items():
                    env_file.write(f"export {key}={shlex.quote(value)}\n")

    print("Application deployed successfully")


with DAG(
    dag_id="store_transactions_etl",
    description="RustFS to PostgreSQL automated ETL pipeline",
    start_date=pendulum.datetime(2026, 12, 1, tz="Europe/Istanbul"),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["dataops", "week14", "etl"]
) as dag:

    deploy = deploy_application()

    run_etl = SSHOperator(
        task_id="run_etl",
        ssh_conn_id="spark_ssh",
        command=(
            "set -e; "
            ". /home/ssh_train/.etl_env; "
            "/usr/local/bin/python "
            "/home/ssh_train/clean_transactions.py"
        ),
        cmd_timeout=300,
        do_xcom_push=False
    )

    deploy >> run_etl
