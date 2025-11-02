from airflow.sdk import dag, task, task_group
from datetime import datetime


@dag(
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["sequential-taskgroups-example"],
)
def sequential_taskgroups_dag():
    """DAG demonstrating sequential TaskGroups in Airflow 3 SDK."""

    @task
    def start():
        print("Starting the data pipeline...")

    @task
    def end():
        print("Pipeline completed successfully!")

    # ──────────────────────────────
    # Task Group 1: Extract
    # ──────────────────────────────
    @task_group(group_id="extract", tooltip="Extract data from various sources")
    def extract_group():
        @task
        def extract_from_api():
            print("Extracting data from API")

        @task
        def extract_from_db():
            print("Extracting data from database")

        extract_from_api() >> extract_from_db()

    # ──────────────────────────────
    # Task Group 2: Transform
    # ──────────────────────────────
    @task_group(group_id="transform", tooltip="Transform and clean data")
    def transform_group():
        @task
        def clean_data():
            print("Cleaning data...")

        @task
        def enrich_data():
            print("Enriching data...")

        clean_data() >> enrich_data()

    # ──────────────────────────────
    # Task Group 3: Load
    # ──────────────────────────────
    @task_group(group_id="load", tooltip="Load processed data to target")
    def load_group():
        @task
        def write_to_warehouse():
            print("Writing data to warehouse...")

        @task
        def update_audit_logs():
            print("Updating audit logs...")

        write_to_warehouse() >> update_audit_logs()

    # ──────────────────────────────
    # DAG-level chaining
    # ──────────────────────────────
    start() >> extract_group() >> transform_group() >> load_group() >> end()


# DAG registration
sequential_taskgroups_dag()
