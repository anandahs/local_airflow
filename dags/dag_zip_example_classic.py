from airflow.sdk import dag, task
from airflow.providers.standard.operators.python import PythonOperator

from datetime import datetime

@dag('dag_zip_example_classic', start_date=datetime(2022, 1 ,1), schedule='@once', catchup=False)
def dag_zip_example_classic():
    """dag demonstrating zip functionality"""

    @task
    def get_path():
        return ['/usr/local/', '/bin/test/', '/home/me/']


    file_names = PythonOperator(
        task_id='get_filenames',
        python_callable=lambda: ['file_a', 'file_b', 'file_c']
    )
    
    @task
    def get_extensions():
        return ['.txt', '.zip', '.parquet']

    download = PythonOperator(
        task_id='download',
        python_callable=lambda file_a, file_b, file_c: print(f'{file_a} {file_b} {file_c}'),
        op_args=get_path().zip(file_names.output, get_extensions())
    )
   
dag_zip_example_classic()