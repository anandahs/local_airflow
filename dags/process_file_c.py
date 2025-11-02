from airflow.sdk import dag, task
from pendulum import datetime

@dag(start_date=datetime(2024, 1, 1), 
         schedule="@daily", catchup=False, tags=["dynamic dags"])
def process_file_c():
    """
    DAG to process data from a file.
    """
    @task
    def extract(file_name: str):
        print(f"Extracting data from {file_name}")
        return f"{file_name}"
    
    @task
    def process(file_name: str):
        print(f"Processing data from {file_name}")
        return f"{file_name}"
    
    @task
    def send_email(file_name: str):
        print(f"Sending email for {file_name}")

    send_email(process(extract("file_c.json")))

process_file_c()