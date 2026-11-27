"""Ежедневный DAG ETL-конвейера интернет-магазина DummyJSON Store."""
from datetime import timedelta

import pendulum
from airflow import DAG
from airflow.exceptions import AirflowException
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator
from airflow.utils.state import TaskInstanceState
from airflow.utils.trigger_rule import TriggerRule

from etl.config import get_config
from etl.extract import cbr, dummyjson, orders
from etl.load.dds import run_load_dds
from etl.load.marts import run_build_marts
from etl.notify import send
from etl.quality.run import validate_marts, validate_staging
from etl.transform.run import run_transform

CFG = get_config()
TZ = pendulum.timezone(CFG["timezone"])
DS = "{{ ds }}"                                    # дата загрузки (load_date)

default_args = {
    "owner": "data-engineering",
    "retries": 3,                                  # NFR-5
    "retry_delay": timedelta(seconds=60),
    "retry_exponential_backoff": True,
    "execution_timeout": timedelta(minutes=30),
}


def py(task_id, fn, **kwargs):
    return PythonOperator(task_id=task_id, python_callable=fn, op_kwargs=kwargs)


def report(**context):
    """Сообщает итог и роняет прогон, если упала любая задача."""
    run = context["dag_run"]
    bad = (TaskInstanceState.FAILED, TaskInstanceState.UPSTREAM_FAILED)
    failed = [t.task_id for t in run.get_task_instances()
              if t.task_id != "notify" and t.state in bad]
    if failed:
        send(f"ETL {context['ds']}: ОШИБКА, задачи: {', '.join(failed)}")
        raise AirflowException(f"Упавшие задачи: {failed}")
    send(f"ETL {context['ds']}: успешно")


with DAG(
    dag_id="shop_etl",
    schedule=CFG["schedule"],                      # 05:00 по Самаре (FR-4.1)
    start_date=pendulum.datetime(2026, 11, 1, tz=TZ),
    catchup=False, max_active_runs=1,
    dagrun_timeout=timedelta(hours=2),             # до 07:00 (NFR-12)
    default_args=default_args, tags=["etl", "dummyjson"],
) as dag:
    start = EmptyOperator(task_id="start")
    extract = [
        py("extract_products", dummyjson.extract_products, load_date=DS),
        py("extract_users", dummyjson.extract_users, load_date=DS),
        py("extract_carts", dummyjson.extract_carts, load_date=DS),
        py("extract_orders", orders.extract_orders, load_date=DS,
           window_end="{{ data_interval_end.isoformat() }}"),
        py("extract_rates_cbr", cbr.extract_rates, load_date=DS),
    ]
    transform = py("transform", run_transform, load_date=DS)
    check_staging = py("validate_staging", validate_staging, load_date=DS)
    load_dds = py("load_dds", run_load_dds, load_date=DS)
    build_marts = py("build_marts", run_build_marts, load_date=DS)
    check_marts = py("validate_marts", validate_marts, load_date=DS)
    notify = PythonOperator(task_id="notify", python_callable=report,
                            trigger_rule=TriggerRule.ALL_DONE, retries=0)

    start >> extract >> transform >> check_staging >> load_dds
    load_dds >> build_marts >> check_marts >> notify
