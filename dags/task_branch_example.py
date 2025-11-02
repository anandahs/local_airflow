from airflow.sdk import task, task_group, dag
from pendulum import datetime
from airflow.operators.python import get_current_context


@dag(start_date=datetime(2024, 1, 1), 
     schedule="@daily", catchup=False, tags=["task group example"]) 
def task_group_example_dag():

    @task
    def start():
        context_data = get_current_context()
        print(f"Dag Run ID: {context_data['dag_run'].run_id}")
        print(f"Dag Run ID: {context_data['data_interval_start']}")
        print(f"Dag Run ID: {context_data['data_interval_end']}")
        print(f"Dag Run ID: {context_data['ds']}")
        print("Starting the task group example!")

    @task.branch
    def choose_path(value: str):
        value = int(value)
        if value > 10:
            return "task_high"
        else:
            return "task_low"

    chosen = choose_path("{{ dag_run.conf['value'] }}")

    @task
    def task_high():
        print("Value is high!")
    
    @task
    def task_low():
        print("Value is low!")

    @task
    def end():
        print("All the tasks are done!")

    start() >> chosen >> [task_high(), task_low()]

task_group_example_dag()