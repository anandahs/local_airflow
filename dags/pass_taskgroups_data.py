from airflow.sdk import task, dag, task_group
from datetime import datetime  


@task_group(group_id="data_tasks", tooltip="Data Tasks Group")
def pass_data_tasks_group(file_path:str):
    @task
    def read_data(file_path: str):
        print(f"Reading data from {file_path}")

    @task
    def process_data(file_path: str):
        print(f"Processing data from {file_path}")

    @task
    def write_data(file_path: str):
        print(f"Writing data to {file_path}")

    read_data(file_path) >> process_data(file_path) 

@dag(start_date=datetime(2024, 1, 1), schedule="@daily", catchup=False, tags=["task group example"])
def pass_data_task_group_example_dag():
    
    @task
    def get_file_paths():
        return "/path/to/file1.csv"
    
    file_path = get_file_paths()
    data_tasks = pass_data_tasks_group(file_path)

pass_data_task_group_example_dag()