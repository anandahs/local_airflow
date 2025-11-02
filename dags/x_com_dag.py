from airflow.sdk import dag, task, Context


@dag(schedule=None, max_consecutive_failed_dag_runs=1, 
        start_date=None, description='DAG to test XCom', tags=['x com'])
def x_com_dag():

    @task
    def push_xcom(**context: Context):
        val= 80000000
        print(f"Pushing value: {val}")
        context['ti'].xcom_push(key='my_key', value=val)
        return {'message': 'Hello from XCom!'}

    @task
    def pull_xcom(**context: Context):
        data = context['ti'].xcom_pull(task_ids='push_xcom', key='my_key')
        print(f"Pulled value: {data}")

    push_xcom() >> pull_xcom()

# Instantiate the DAG
x_com_dag()