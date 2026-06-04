# from airflow import DAG
# from airflow.operators.bash import BashOperator
# from datetime import datetime

# with DAG(
#     dag_id="pipelineforge_gold_snowflake",
#     start_date=datetime(2025, 1, 1),
#     schedule="@hourly",
#     catchup=False
# ) as dag:

#     # gold_layer = BashOperator(
#     #     task_id="gold_layer",
#     #     bash_command="""
#     #     cd /opt/pipelineforge &&
#     #     python spark/gold_batch.py
#     #     """
#     # )

#     load_snowflake = BashOperator(
#         task_id="load_snowflake",
#         bash_command="""
#         cd /opt/pipelineforge &&
#         python snowflake/load_gold_to_snowflake.py
#         """
#     )

#     # gold_layer >> load_snowflake

from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="pipelineforge_gold_snowflake",
    start_date=datetime(2025,1,1),
    schedule="@hourly",
    catchup=False
) as dag:

    load_snowflake = BashOperator(
        task_id="load_snowflake",
        bash_command="""
        cd /opt/pipelineforge &&
        python3 snowflake/load_gold_to_snowflake.py
        """
    )