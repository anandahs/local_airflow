from airflow.sdk import dag, task, Context


@dag(schedule=None, max_consecutive_failed_dag_runs=1, 
        start_date=None, description='DAG to test XCom', tags=['x com'])
def x_com_multi_value_dag():

    @task
    def task_a(ti):
        val= 10
        print(f"Pushing value from task_a: {val}")
        ti.xcom_push(key='my_key', value=val)
      

    @task
    def task_b(ti):
        val= 20
        print(f"Pushing value from task_b: {val}")
        ti.xcom_push(key='my_key', value=val)

    @task
    def task_c(ti):
        my_keys = ti.xcom_pull(task_ids=["task_a","task_b"], key='my_key')
        print(f"Pulled values from task_a and task_b in task_c: {my_keys}")

    task_a() >> task_b() >> task_c()

# Instantiate the DAG
x_com_multi_value_dag()