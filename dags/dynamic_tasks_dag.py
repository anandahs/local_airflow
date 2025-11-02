from airflow.sdk import dag, task
from airflow.providers.standard.operators.bash import BashOperator
import random

@dag(schedule=None, max_consecutive_failed_dag_runs=1, 
     start_date=None, description='DAG with Dynamic Tasks', tags=['dynamic tasks'])
def dynamic_tasks_dag():

    @task
    def get_file_names():
        # In a real scenario, this could fetch file names from a database or an API
        return [f'file_{i}.txt' for i in range(1, random.randint(3, 6))]


    @task
    def dynamic_task(folder_name:str, file_name: str):
        return f"ls {folder_name}/{file_name}; exit 0"

    # file_names = ['file1.txt', 'file2.txt', 'file3.txt']

    files = dynamic_task.partial(folder_name='/tmp/').expand(file_name=get_file_names())  
    # This will create a separate task instance for each file name

    BashOperator.partial(
        task_id='list_files',
    ).expand(bash_command=files)

# Instantiate the DAG
dynamic_tasks_dag()