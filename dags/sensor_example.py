from airflow import DAG
from airflow.sensors.python import PythonSensor
from pendulum import datetime

def _condition():
    return False

with DAG(
    dag_id="sensor",
    start_date=datetime(2021, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["sensor_example"],
):
   wait_for_condition = PythonSensor(
        task_id="wait_for_condition",
        python_callable=_condition,
        poke_interval=5,
        timeout=40,
    )