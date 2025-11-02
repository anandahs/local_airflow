from airflow.decorators import dag, task
from airflow.sensors.filesystem import FileSensor
from datetime import datetime

@dag(
    schedule=None,
    start_date=datetime(2023, 1, 1),
    tags=['sensor'],
    catchup=False
)
def blocking_dag_second():

    @task
    def runme():
        print("Hi")

    runme()

blocking_dag_second()