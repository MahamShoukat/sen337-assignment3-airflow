"""DAG 1: Chai stall sales report (fan-out and fan-in)."""
import csv
import os
from datetime import datetime
from pathlib import Path

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import PythonOperator

DATA_DIR = Path(os.getenv("SEN337_DATA_DIR", Path(__file__).parent / "data"))
RAW_FILE = DATA_DIR / "stall_sales_raw.csv"
CLEAN_FILE = DATA_DIR / "stall_sales_clean.csv"
REPORT_FILE = DATA_DIR / "stall_report.txt"


def generate_sales():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    rows = [
        ["item", "quantity", "price"],
        ["chai", 40, 60],
        ["paratha", 25, 90],
        ["samosa", 30, 40],
        ["biscuit", "", 20],  # bad row: quantity is missing
        ["lassi", 10, 150],
    ]
    with open(RAW_FILE, "w", newline="") as f:
        csv.writer(f).writerows(rows)


def clean_sales():
    with open(RAW_FILE) as f:
        good = [row for row in csv.DictReader(f) if row["quantity"]]
    with open(CLEAN_FILE, "w", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=["item", "quantity", "price"])
        writer.writeheader()
        writer.writerows(good)
    print(f"Kept {len(good)} clean rows")


def read_clean():
    with open(CLEAN_FILE) as f:
        return list(csv.DictReader(f))


def total_revenue():
    return sum(int(r["quantity"]) * int(r["price"]) for r in read_clean())


def total_items():
    return sum(int(r["quantity"]) for r in read_clean())


def best_seller():
    return max(read_clean(), key=lambda r: int(r["quantity"]))["item"]


def write_report(ti):
    lines = [
        f"Total revenue (Rs): {ti.xcom_pull(task_ids='total_revenue')}",
        f"Total items sold: {ti.xcom_pull(task_ids='total_items')}",
        f"Best seller: {ti.xcom_pull(task_ids='best_seller')}",
    ]
    REPORT_FILE.write_text("\n".join(lines) + "\n")
    print(REPORT_FILE.read_text())


with DAG(
    dag_id="chai_stall_sales_report",
    description="Cleans chai stall sales and computes three metrics in parallel",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
) as dag:
    generate = PythonOperator(task_id="generate_sales", python_callable=generate_sales)
    clean = PythonOperator(task_id="clean_sales", python_callable=clean_sales)
    revenue = PythonOperator(task_id="total_revenue", python_callable=total_revenue)
    items = PythonOperator(task_id="total_items", python_callable=total_items)
    best = PythonOperator(task_id="best_seller", python_callable=best_seller)
    report = PythonOperator(
        task_id="write_report",
        python_callable=write_report,
        trigger_rule="all_done",  # runs even if one metric task fails
    )

    generate >> clean >> [revenue, items, best] >> report
