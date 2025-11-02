from airflow.sdk import dag, task, task_group
from datetime import datetime


@task_group(group_id="data_processing", tooltip="Data Processing Tasks")
def task_group_example():
    @task
    def extract_data():
        print("Extracting data...")

    @task
    def transform_data():
        print("Transforming data...")

    @task
    def load_data():
        print("Loading data...")

    extract_data() >> transform_data() >> load_data()


@dag(
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["task group example"],
)
def task_group_example_dag_test():

    data_processing = task_group_example()

    @task
    def start():
        print("Starting the task group example!")

    @task
    def end():
        print("Running the dashboard now that all tasks are done!")

    start() >> data_processing >> end()


task_group_example_dag_test()

