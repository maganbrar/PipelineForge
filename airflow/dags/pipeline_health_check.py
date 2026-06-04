from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="pipeline_health_check",
    start_date=datetime(2025,1,1),
    schedule="*/15 * * * *",
    catchup=False
) as dag:

    bronze_check = BashOperator(
        task_id="bronze_check",
        bash_command="test -d /opt/pipelineforge/delta/bronze"
    )

    silver_check = BashOperator(
        task_id="silver_check",
        bash_command="test -d /opt/pipelineforge/delta/silver"
    )

    gold_check = BashOperator(
        task_id="gold_check",
        bash_command="test -d /opt/pipelineforge/delta/gold"
    )

    bronze_check >> silver_check >> gold_check