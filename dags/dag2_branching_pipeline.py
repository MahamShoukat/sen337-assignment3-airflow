"""DAG 2: Predict chai cups from temperature, then promote or reject the model."""
import csv
import json
import os
from datetime import datetime, timedelta
from pathlib import Path

from airflow.sdk import DAG
from airflow.providers.standard.operators.python import BranchPythonOperator, PythonOperator

DATA_DIR = Path(os.getenv("SEN337_DATA_DIR", Path(__file__).parent / "data"))
DATA_FILE = DATA_DIR / "chai_weather.csv"
MAX_ERROR = 5.0      # promote only if average error is at most 5 cups
FORCE_FAIL = False   # set True in the demo to show retries


def ingest():
    DATA_DIR.mkdir(parents=True, exist_ok=True)
    # (temperature in C, cups of chai sold)
    rows = [(14, 92), (16, 88), (18, 83), (20, 80), (22, 74),
            (24, 71), (26, 65), (28, 62), (30, 55), (32, 52)]
    with open(DATA_FILE, "w", newline="") as f:
        writer = csv.writer(f)
        writer.writerow(["temperature", "cups"])
        writer.writerows(rows)


def read_data():
    with open(DATA_FILE) as f:
        return [(float(r["temperature"]), float(r["cups"])) for r in csv.DictReader(f)]


def validate():
    if FORCE_FAIL:
        raise ValueError("Forced failure to show retries")
    data = read_data()
    if len(data) < 5 or any(cups < 0 for _, cups in data):
        raise ValueError("Data is not valid")
    print(f"{len(data)} valid rows")


def train():
    """Fit a straight line: cups = slope * temperature + intercept."""
    data = read_data()
    mean_x = sum(x for x, _ in data) / len(data)
    mean_y = sum(y for _, y in data) / len(data)
    slope = (sum((x - mean_x) * (y - mean_y) for x, y in data)
             / sum((x - mean_x) ** 2 for x, _ in data))
    model = {"slope": slope, "intercept": mean_y - slope * mean_x}
    print(model)
    return model  # saved in XCom automatically


def evaluate(ti):
    model = ti.xcom_pull(task_ids="train")
    errors = [abs(model["slope"] * x + model["intercept"] - y) for x, y in read_data()]
    mae = round(sum(errors) / len(errors), 2)
    print(f"Average error: {mae} cups")
    return mae  # saved in XCom automatically


def choose_path(ti):
    mae = ti.xcom_pull(task_ids="evaluate")
    return "promote_model" if mae <= MAX_ERROR else "reject_model"


def promote_model(ti):
    model = ti.xcom_pull(task_ids="train")
    (DATA_DIR / "model.json").write_text(json.dumps(model))
    print("Model promoted and saved")


def reject_model(ti):
    print(f"Model rejected, error was {ti.xcom_pull(task_ids='evaluate')}")


def finish():
    print("Pipeline finished")


with DAG(
    dag_id="chai_demand_model_pipeline",
    description="Trains a chai demand model and promotes or rejects it",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
) as dag:
    t_ingest = PythonOperator(task_id="ingest", python_callable=ingest)
    t_validate = PythonOperator(
        task_id="validate",
        python_callable=validate,
        retries=2,
        retry_delay=timedelta(seconds=10),
    )
    t_train = PythonOperator(task_id="train", python_callable=train)
    t_evaluate = PythonOperator(task_id="evaluate", python_callable=evaluate)
    t_branch = BranchPythonOperator(task_id="choose_path", python_callable=choose_path)
    t_promote = PythonOperator(task_id="promote_model", python_callable=promote_model)
    t_reject = PythonOperator(task_id="reject_model", python_callable=reject_model)
    t_finish = PythonOperator(
        task_id="finish",
        python_callable=finish,
        trigger_rule="none_failed_min_one_success",  # one branch is always skipped
    )

    t_ingest >> t_validate >> t_train >> t_evaluate >> t_branch
    t_branch >> [t_promote, t_reject] >> t_finish
