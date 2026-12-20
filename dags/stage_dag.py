from datetime import datetime, timezone
from airflow.decorators import dag, task
from pipeline.transform.load_stage_jobs import load_stage_jobs
from pipeline.transform.clean_stage_jobs import clean_stage_jobs

@dag(
    dag_id="arbeitnow_stage_jobs",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["stage", "stage_jobs", "load_stage_jobs","clean_stage_jobs", "production"]
)
def stage_pipeline():

    @task
    def load_stage_task(ds_nodash: str = None):
        target_date = ds_nodash or datetime.now(timezone.utc).strftime("%Y%m%d")
        load_stage_jobs(start_date=target_date, end_date=target_date)
        return target_date

    @task
    def clean_stage_task(ds_nodash: str = None):
        target_date = ds_nodash or datetime.now(timezone.utc).strftime("%Y%m%d")
        print(f"Cleaning stage database records for range: {target_date} to {target_date}")
        clean_stage_jobs(start_date=target_date, end_date=target_date)

    # Wire dependencies via the run_date token
    load_stage_task() >> clean_stage_task()


stage_pipeline()