"""Daily, replayable cleaned-lake to PostgreSQL warehouse pipeline."""

from __future__ import annotations

import logging
import os
from datetime import datetime

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator, get_current_context
from airflow.utils.email import send_email

from factoryiq.batch.aggregate import refresh_daily_line_kpis
from factoryiq.batch.loader import stage_cleaned_events
from factoryiq.batch.transform import load_warehouse_facts

LOGGER = logging.getLogger(__name__)


def _interval() -> tuple[datetime, datetime]:
    context = get_current_context()
    return context["data_interval_start"], context["data_interval_end"]


def load_and_transform_interval() -> None:
    start, end = _interval()
    staged = stage_cleaned_events(start, end)
    loaded = load_warehouse_facts(start, end)
    LOGGER.info(
        "Batch interval %s to %s read %d cleaned events and loaded facts %s",
        start,
        end,
        staged,
        loaded,
    )


def refresh_interval_kpis() -> None:
    start, end = _interval()
    refreshed = refresh_daily_line_kpis(start, end)
    LOGGER.info(
        "Batch interval %s to %s refreshed %d daily line KPI row(s)",
        start,
        end,
        refreshed,
    )


def notify_failure(context: dict[str, object]) -> None:
    task_instance = context["task_instance"]
    exception = context.get("exception")
    LOGGER.error(
        "FactoryIQ batch task %s failed for DAG run %s: %s",
        task_instance.task_id,
        context.get("run_id"),
        exception,
    )
    recipients = [
        address.strip()
        for address in os.environ.get("FACTORYIQ_ALERT_EMAIL", "").split(",")
        if address.strip()
    ]
    if recipients:
        send_email(
            to=recipients,
            subject=f"FactoryIQ batch task failed: {task_instance.task_id}",
            html_content=(
                f"<p>FactoryIQ batch task <strong>{task_instance.task_id}</strong> "
                f"failed for run {context.get('run_id')}.</p><pre>{exception}</pre>"
            ),
        )


with DAG(
    dag_id="factoryiq_daily_batch",
    description="Load cleaned event partitions into the warehouse and refresh daily KPIs.",
    schedule="@daily",
    start_date=pendulum.datetime(2025, 1, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "factoryiq",
        "retries": 3,
        "retry_delay": pendulum.duration(minutes=5),
        "on_failure_callback": notify_failure,
    },
    tags=["factoryiq", "batch", "warehouse"],
) as dag:
    load_task = PythonOperator(
        task_id="stage_and_transform",
        python_callable=load_and_transform_interval,
    )
    aggregate_task = PythonOperator(
        task_id="refresh_daily_line_kpis",
        python_callable=refresh_interval_kpis,
    )
    load_task >> aggregate_task
