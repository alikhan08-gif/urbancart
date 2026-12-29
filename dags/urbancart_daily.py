"""
UrbanCart daily sales pipeline (Week 3).

Every day at 06:00 Tashkent time, load yesterday's POS files into the warehouse, check the data
quality, publish the mart and write the daily report.
"""
from __future__ import annotations

import datetime as dt

import pendulum
from airflow.exceptions import AirflowFailException
from airflow.providers.standard.sensors.python import PythonSensor
from airflow.sdk import DAG, Variable, task

TZ = "Asia/Tashkent"


def get_business_date(logical_date) -> dt.date:
    """The run of 6 December 06:00 (Tashkent) loads business day 5 December."""
    local = pendulum.instance(logical_date).in_timezone(TZ)
    return dt.date(local.year, local.month, local.day) - dt.timedelta(days=1)


def get_landing_dir() -> str:
    return Variable.get("urbancart_landing_dir", default="/opt/airflow/data/landing")


def get_conn():
    from airflow.providers.postgres.hooks.postgres import PostgresHook

    return PostgresHook(postgres_conn_id="urbancart_dw").get_conn()


def are_sales_ready(logical_date) -> bool:
    from urbancart import files

    min_share = float(Variable.get("urbancart_min_store_share", default="0.8"))
    return files.sales_ready(get_landing_dir(), get_business_date(logical_date), min_share)


with DAG(
    dag_id="urbancart_daily",
    schedule="0 6 * * *",                    # Tashkent time, taken from start_date
    start_date=pendulum.datetime(2026, 12, 2, tz=TZ),
    end_date=pendulum.datetime(2026, 12, 15, 6, tz=TZ),
    catchup=True,
    max_active_runs=1,
    default_args={
        "owner": "data-team",
        "retries": 2,
        "retry_delay": dt.timedelta(minutes=5),
    },
    tags=["urbancart"],
) as dag:

    wait_for_sales = PythonSensor(
        task_id="wait_for_sales",
        python_callable=are_sales_ready,
        mode="reschedule",                   # free the worker slot between two checks
        poke_interval=10 * 60,
        timeout=3 * 60 * 60,
    )

    @task
    def create_tables():
        from contextlib import closing

        from urbancart import warehouse

        with closing(get_conn()) as conn:
            warehouse.create_tables(conn)

    @task
    def load_sales(logical_date=None) -> dict:
        from contextlib import closing

        from urbancart import files, transform, warehouse

        landing_dir = get_landing_dir()
        day = get_business_date(logical_date)
        expected = files.expected_stores(landing_dir, day)
        catalog = transform.load_catalog(landing_dir)

        batches = {}
        for store_id, path in files.list_sales_files(landing_dir, day).items():
            if store_id in expected:
                batches[store_id] = transform.read_sales_file(path, day, catalog)

        with closing(get_conn()) as conn:
            warehouse.load_sales(conn, day, batches)

        return {
            "business_date": day.isoformat(),
            "stores": len(batches),
            "rows_loaded": sum(len(b.rows) for b in batches.values()),
        }

    @task
    def check_quality(logical_date=None):
        from contextlib import closing

        from urbancart import warehouse

        day = get_business_date(logical_date)
        max_reject_rate = float(Variable.get("urbancart_max_reject_rate", default="0.05"))
        with closing(get_conn()) as conn:
            problems = warehouse.check_quality(conn, day, max_reject_rate)
        if problems:
            # bad data stays bad after a retry, so fail right away
            raise AirflowFailException(f"Quality check failed for {day}: {', '.join(problems)}")

    @task
    def build_daily_summary(logical_date=None):
        from contextlib import closing

        from urbancart import warehouse

        with closing(get_conn()) as conn:
            warehouse.build_daily_summary(conn, get_business_date(logical_date))

    @task
    def write_report(logical_date=None):
        import json
        from contextlib import closing
        from pathlib import Path

        from urbancart import files, report

        landing_dir = get_landing_dir()
        day = get_business_date(logical_date)
        with closing(get_conn()) as conn:
            result = report.build_report(
                conn, day,
                files.expected_stores(landing_dir, day),
                files.list_sales_files(landing_dir, day),
            )

        reports_dir = Path(Variable.get("urbancart_reports_dir", default="/opt/airflow/reports"))
        reports_dir.mkdir(parents=True, exist_ok=True)
        (reports_dir / f"{day}.json").write_text(json.dumps(result, indent=2), encoding="utf-8")

    [wait_for_sales, create_tables()] >> load_sales() >> check_quality() >> build_daily_summary() >> write_report()
