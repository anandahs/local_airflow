from airflow.sdk import dag
from pendulum import datetime
from airflow.providers.standard.operators.bash import BashOperator

def days_to_now(date_interval_start, starting_date):
    return (date_interval_start - starting_date).days

@dag(start_date=datetime(2024, 1, 1), 
         schedule="@daily", catchup=False, tags=["templating bash dags"], user_defined_macros={
             "days_to_now": days_to_now})
def templating_bash_dag2():

    run_bash_script = BashOperator(
        task_id="run_bash_script",
        bash_command="echo Days since {{dag.start_date}} is {{days_to_now(data_interval_start, dag.start_date)}}"
    )

templating_bash_dag2()