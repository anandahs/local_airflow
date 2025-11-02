from airflow.sdk import dag, task, Context
from my_packages.packages_a.module_a import TestClass
from my_packages.packages_a.subpackages_a.subpackaged_module_a import get_sample_dataframe
from pendulum import datetime

@dag(schedule=None, max_consecutive_failed_dag_runs=1, 
        start_date=datetime(2023,3,1), description='Module import', tags=['Module Import'])
def test_module_dag():

    @task
    def import_and_use_module(**context: Context):
        current_time = TestClass.my_time()
        print(f"Current time from TestClass: {current_time}")

    @task
    def import_dataframe(**context: Context):
        df = get_sample_dataframe()
        print("Sample DataFrame:")
        print(df)   

    

    import_and_use_module() >> import_dataframe()

# Instantiate the DAG
test_module_dag()    



