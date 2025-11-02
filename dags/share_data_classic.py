from airflow.sdk import task, dag
from pendulum import datetime
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

@dag(start_date=datetime(2024, 1, 1), 
     schedule="@daily", catchup=False, tags=["share data classic"])
def share_data_classic_dag():

    generate_task = PythonOperator(
        task_id='generate_numbers',
        python_callable=lambda ti:5,
    )

    print_task = BashOperator(
        task_id='print_numbers',
        bash_command=f"echo value from process_number task: {generate_task.output}"
    )

    generate_task >> print_task

share_data_classic_dag()