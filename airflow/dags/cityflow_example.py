from datetime import UTC, datetime, timedelta

from airflow.operators.empty import EmptyOperator

from airflow import DAG

with DAG(
    dag_id="cityflow_smoke_example",
    start_date=datetime(2024, 1, 1, tzinfo=UTC),
    schedule=timedelta(days=1),
    catchup=False,
    tags=["cityflow", "example"],
) as dag:
    EmptyOperator(task_id="cityflow_example_task")
