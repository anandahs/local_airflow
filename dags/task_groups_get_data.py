from airflow.sdk import task, dag, task_group
from datetime import datetime


@task_group
def get_analytic_data():
    @task
    def get_facts():
        print("Getting facts data...")    
        return {'avg': 100, 'count': 2500}
    
    @task
    def get_dimensions():
        print("Getting dimensions data...")
        return {'department': 'electronics'}

    facts = get_facts()
    dimensions = get_dimensions()

    return {'facts': facts, 'dimensions': dimensions}

@dag(start_date=datetime(2024, 1, 1), schedule='@daily', catchup=False, tags=['task group example'])
def task_groups_get_data_dag():

    analytic_data = get_analytic_data()

    @task
    def process_data(analytic_data):
        facts = analytic_data['facts']
        dimensions = analytic_data['dimensions']
        print(f"Processing data with facts: {facts} and dimensions: {dimensions}")

    process_data(analytic_data)  

task_groups_get_data_dag()

        
    
