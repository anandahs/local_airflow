from airflow.sdk import dag, task
from pendulum import datetime
import requests

from airflow.sdk.bases.sensor import PokeReturnValue


@dag(schedule='@daily', start_date=datetime(2023, 1, 1), tags=['sensor'], catchup=False)
def sensor_decorator_example():

    @task.sensor(poke_interval=30, timeout=3600, mode='poke')
    def check_shibe_availability() -> PokeReturnValue:
        response = requests.get("http://shibe.online/api/shibes?count=1&urls=true")
        status_code = response.status_code
        print(f"Fetched status code: {status_code}")
       

        if status_code == 200:
            condition_met = True
            print(f"shib available: {response}")
        else:
            condition_met = False
            print(f"shib not available, status code: {status_code}")

        return PokeReturnValue(is_done=condition_met, xcom_value=status_code)

    @task
    def print_shib_picture_url_status_code(url):
        print(f"Shib picture URL: {url}")

    print_shib_picture_url_status_code(check_shibe_availability())

sensor_decorator_example()