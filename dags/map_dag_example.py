from airflow.sdk import task, dag
from datetime import datetime

from airflow.providers.standard.operators.python import PythonOperator

@dag('map_dag_example', start_date=datetime(2022, 1 ,1), schedule='@daily', catchup=False, tags=['map example'])
def map_dag_example():

    start = PythonOperator(
        task_id='start', 
        python_callable=lambda: ['/user/folder1', '/user/folder2', '/user/folder3']
    )

    folders_list = start.output.map(lambda folder: folder+ '/data')

    end = PythonOperator(
        task_id='end',
        python_callable=lambda folders_list: print([path for path in folders_list]),
        op_args=[folders_list]
    )  


map_dag_example()