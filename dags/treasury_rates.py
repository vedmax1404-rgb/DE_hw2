from datetime import datetime, timedelta, timezone

from airflow.exceptions import AirflowFailException
from airflow.sdk import Param, dag, get_current_context, task

from rates import apply_batch, build_history, stage_batch, validate_batch


@dag(
    dag_id="treasury_rates",
    start_date=datetime(2025, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=10)},
    params={
        "batch_id": Param("2025-q1", type="string", pattern=r"^[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}$"),
        "origin": Param("file", enum=["file", "api"]),
        "report_date": Param(None, type=["null", "string"], description="YYYY-MM-DD, only required for API"),
    },
)
def treasury_rates():
    @task
    def extract():
        params = get_current_context()["params"]
        return stage_batch(params["batch_id"], params["origin"], params["report_date"])

    @task
    def check_quality(batch_id):
        try:
            return validate_batch(batch_id)
        except ValueError as error:
            raise AirflowFailException(str(error)) from error

    @task
    def load_ods(batch_id):
        apply_batch(batch_id)

    @task
    def dbt_history():
        build_history()

    load_ods(check_quality(extract())) >> dbt_history()


treasury_rates()
