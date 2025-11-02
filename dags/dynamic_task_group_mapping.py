from airflow.sdk import task, dag, task_group
from datetime import datetime


@task_group(group_id="dynamic_tasks", tooltip="Dynamic Task Group Example")
def process_file(file_name: str):
    @task
    def read_file(file_name: str):
        print(f"Reading file {file_name}")  

    @task
    def process_file(file_name: str):
        print(f"Processing file {file_name}")

    read_file(file_name) >> process_file(file_name)

@dag(start_date=datetime(2024, 1, 1), schedule='@daily', catchup=False, tags=['dynamic task group example'])
def dynamic_task_group_mapping_dag():

    @task
    def get_file_list():
        return ["file1.csv", "file2.csv", "file3.csv"]

    file_list = get_file_list()
    mapped_groups = process_file.expand(file_name=file_list)  

    print("All dynamic task groups have been created and are running.")

dynamic_task_group_mapping_dag()