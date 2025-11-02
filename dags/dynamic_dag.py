from airflow.sdk import dag, task
from pendulum import datetime

def create_dynamic_dag(filename: str):

   with dag(
       dag_id=f'dynamic_dag_{filename}',
       schedule=None,
       max_consecutive_failed_dag_runs=1,
       start_date=datetime(2024, 1, 1),
       description='DAG with Dynamic Tasks based on filename',
       tags=['dynamic', 'filename']
   ) as dynamic_dag:

       @task
       def  extract_data(file: str):
           print(f"Extracting data from {file}")
           return f"{file}"

       @task
       def transform_data(file_name: str):
            print(f"Transforming data from {file_name}")
            return f"{file_name}"
       @task
       def load_data(file_name: str):
            print(f"Loading data from {file_name}")
            return f"{file_name}"
       
       
       load_data(transform_data(extract_data(filename)))

   return dynamic_dag

for file in ['data1.csv', 'data2.csv', 'data3.csv']:
    globals()[f'dynamic_dag_{file}'] = create_dynamic_dag(file)