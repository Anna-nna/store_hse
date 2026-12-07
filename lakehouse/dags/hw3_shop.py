"""Ежедневный пайплайн магазина: staging -> intermediate -> facts -> dimensions -> check.

За каждый день из диапазона данных в iceberg.raw (2026-03-01 .. 2026-07-11) создаётся
отдельный плановый запуск. Расчёт идемпотентен: facts и dimensions используют MERGE.
"""

from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.decorators import dag, task
from airflow.exceptions import AirflowException
from airflow.operators.python import get_current_context
from airflow.providers.trino.hooks.trino import TrinoHook

SQL_DIR = Path("/opt/hw3/sql")
TRINO_CONN_ID = "trino_shop"


def read_sql(file_name: str, day: str | None = None) -> str:
    """Читает SQL-файл и подставляет дату запуска вместо {{ ds }}."""
    sql = (SQL_DIR / file_name).read_text(encoding="utf-8")
    return sql if day is None else sql.replace("{{ ds }}", day)


def run_sql_file(file_name: str, day: str | None = None) -> None:
    hook = TrinoHook(trino_conn_id=TRINO_CONN_ID)
    hook.run(read_sql(file_name, day), split_statements=True)


@dag(
    dag_id="hw3_shop",
    schedule="0 0 * * *",                                  # каждый день в полночь, считаем предыдущие сутки
    start_date=pendulum.datetime(2026, 3, 1, tz="UTC"),    # первый день заказов в raw
    end_date=pendulum.datetime(2026, 7, 11, tz="UTC"),     # последний день заказов в raw
    catchup=True,                                          # догнать все прошлые периоды
    max_active_runs=1,                                     # только один активный запуск
    default_args={
        "owner": "student",
        "retries": 3,                                      # повторные попытки при временном сбое
        "retry_delay": timedelta(seconds=30),
    },
    tags=["hw3", "trino", "iceberg"],
)
def hw3_shop():
    @task
    def staging():
        run_sql_file("staging.sql")

    @task
    def intermediate():
        run_sql_file("intermediate.sql")

    @task
    def facts():
        run_sql_file("facts.sql", get_current_context()["ds"])

    @task
    def dimensions():
        run_sql_file("dimensions.sql")

    @task
    def check():
        day = get_current_context()["ds"]
        hook = TrinoHook(trino_conn_id=TRINO_CONN_ID)
        violations = hook.get_records(read_sql("check_day.sql", day))
        if violations:
            details = "; ".join(f"{issue}: {item}" for issue, item in violations)
            raise AirflowException(f"Проверка за {day} не пройдена, найдено нарушений {len(violations)}: {details}")

    staging() >> intermediate() >> facts() >> dimensions() >> check()


hw3_shop()
