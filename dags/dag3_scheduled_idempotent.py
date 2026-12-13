"""DAG 3: Daily chai stall order summary (scheduled and idempotent)."""
import csv
import os
import random
from datetime import datetime
from pathlib import Path

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

DATA_DIR = Path(os.getenv("SEN337_DATA_DIR", Path(__file__).parent / "data"))

# Airflow replaces this with the run's date, e.g. 2026-12-12.
# A manual run without a logical date falls back to the time it was triggered.
RUN_DATE = "{{ (dag_run.logical_date or dag_run.run_after) | ds }}"


def generate_orders(day):
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    random.seed(day)  # same date always gives the same data
    with open(DATA_DIR / f"orders_{day}.csv", "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["order_id", "amount"])
        for order_id in range(1, 21):
            writer.writerow([order_id, random.randint(50, 500)])


def summarize(day):
    with open(DATA_DIR / f"orders_{day}.csv") as f:
        amounts = [int(r["amount"]) for r in csv.DictReader(f)]
    report = DATA_DIR / f"summary_{day}.txt"
    # write_text overwrites, so re-running a date never adds a duplicate
    report.write_text(
        f"Date: {day}\nOrders: {len(amounts)}\nTotal (Rs): {sum(amounts)}\n"
    )


with DAG(
    dag_id="daily_chai_order_summary",
    description="Summarises each day's chai stall orders into a dated file",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
) as dag:
    generate = PythonOperator(
        task_id="generate_orders",
        python_callable=generate_orders,
        op_kwargs={"day": RUN_DATE},
    )
    count_rows = BashOperator(
        task_id="count_rows",
        bash_command=f'wc -l "{DATA_DIR}/orders_{RUN_DATE}.csv"',
    )
    summary = PythonOperator(
        task_id="summarize_orders",
        python_callable=summarize,
        op_kwargs={"day": RUN_DATE},
    )
    show = BashOperator(
        task_id="show_summary",
        bash_command=f'cat "{DATA_DIR}/summary_{RUN_DATE}.txt"',
    )

    generate >> count_rows >> summary >> show
