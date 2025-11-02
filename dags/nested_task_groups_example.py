from airflow.sdk import dag, task, task_group
from datetime import datetime


@dag(
    start_date=datetime(2024, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["nested-taskgroup-example"],
)
def nested_taskgroup_example_dag():
    """DAG demonstrating nested TaskGroups in Airflow 3 SDK."""

    @task
    def start():
        print("Starting pipeline...")

    @task
    def end():
        print("Pipeline complete!")

    # ──────────────────────────────
    # Level 1 TaskGroup: data_pipeline
    # ──────────────────────────────
    @task_group(group_id="data_pipeline", tooltip="Main data pipeline")
    def data_pipeline_group():

        # ──────────────────────────────
        # Level 2 A: Extraction
        # ──────────────────────────────
        @task_group(group_id="extract", tooltip="Extract data from sources")
        def extract_group():
            @task
            def extract_from_api():
                print("Extracting data from API")

            @task
            def extract_from_db():
                print("Extracting data from database")

            extract_from_api() >> extract_from_db()

        # ──────────────────────────────
        # Level 2 B: Transformation
        # ──────────────────────────────
        @task_group(group_id="transform", tooltip="Transform extracted data")
        def transform_group():
            @task
            def clean_data():
                print("Cleaning data")

            @task
            def enrich_data():
                print("Enriching data")

            clean_data() >> enrich_data()

        # ──────────────────────────────
        # Level 2 C: Loading
        # ──────────────────────────────
        @task_group(group_id="load", tooltip="Load data to warehouse")
        def load_group():
            @task
            def write_to_s3():
                print("Writing to S3")

            @task
            def update_metadata():
                print("Updating metadata")

            write_to_s3() >> update_metadata()

        # Connect the nested groups
        extract_group() >> transform_group() >> load_group()

    # ──────────────────────────────
    # DAG-level dependencies
    # ──────────────────────────────
    start() >> data_pipeline_group() >> end()


# DAG registration
nested_taskgroup_example_dag()
