from airflow.sdk import dag, task


@dag(schedule=None, max_consecutive_failed_dag_runs=1, 
        start_date=None, description='DAG to test XCom', tags=['x com'])
def x_com_return_dag():

    @task
    def push_xcom():
        val= 90000000
        print(f"Pushing value: {val}")
        return val

    @task
    def pull_xcom(val:int):
        print(f"Pulled value: {val}")

    val = push_xcom()
    pull_xcom(val)

# Instantiate the DAG
x_com_return_dag()