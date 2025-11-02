from airflow.sdk import dag
from pendulum import datetime
from airflow.providers.standard.operators.python import PythonOperator


def sum_numbers(*args):
    total = 0
    for number in args:
        total += number
    return total

@dag(start_date=datetime(2024, 1, 1), 
         schedule="@daily", catchup=False, tags=["native templating dags"],
         render_template_as_native_obj =True) 
def native_templating_dag():

    sum_numbers_task = PythonOperator(
        task_id="sum_numbers_task", 
        python_callable=sum_numbers,
        op_args="{{ dag_run.conf['numbers'] }}") # Expecting a list of numbers passed via dag_run.conf)}}

native_templating_dag()
