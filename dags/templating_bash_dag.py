from airflow.sdk import dag
from pendulum import datetime
from airflow.providers.standard.operators.bash import BashOperator


@dag(start_date=datetime(2024, 1, 1), 
         schedule="@daily", catchup=False, tags=["templating bash dags"], template_searchpath=["include"])
def templating_bash_dag():

    run_bash_script = BashOperator(
        task_id="run_bash_script",
        bash_command="scripts/scripts.sh"
    )


templating_bash_dag()
