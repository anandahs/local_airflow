from airflow.sdk import dag
from pendulum import datetime
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

@dag(start_date=datetime(2024, 1, 1), 
         schedule="@daily", catchup=False, tags=["templating dags"]) 
def templating_dag():

    get_data = SQLExecuteQueryOperator(
        task_id="run_postgres_query",
        conn_id="my_postgres_connection",
        sql="SELECT EXISTS(SELECT 1 FROM my_table WHERE date='{{ ds }}');"
    )

templating_dag()