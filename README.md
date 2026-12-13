# SEN 337 Assignment 3: Airflow DAGs

**Name:** <MAHAM SHOUKAT>
**Enrollment number:** <02-13232-011>

## DAGs

**DAG 1, `chai_stall_sales_report`:** Generates a small sales CSV for a chai stall, removes bad rows, then computes revenue, items sold and best seller in parallel. A final task writes the report. Shows linear and parallel dependencies, XCom and the `all_done` trigger rule.

**DAG 2, `chai_demand_model_pipeline`:** Ingests temperature and chai sales data, validates it, fits a straight line, measures the average error, then promotes or rejects the model. Shows branching, XCom, retries and the `none_failed_min_one_success` trigger rule.

**DAG 3, `daily_chai_order_summary`:** Creates and summarises each day's orders into a file named with the logical date. Shows a `@daily` schedule, `catchup=False`, `BashOperator` and idempotency.

**Why `catchup=False`:** The stall only needs the latest daily summary, so Airflow should not create runs for every past date since `start_date`.

## Setup

Tested with Apache Airflow 3.4.1 and Python 3.12 (Linux, macOS or Windows with WSL2). Install [uv](https://docs.astral.sh/uv/) first, then from the repository folder:

```bash
uv venv --python 3.12
source .venv/bin/activate
uv pip install -r requirements.txt --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-3.4.1/constraints-3.12.txt"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
airflow standalone
```

Open http://localhost:8080 and log in as `admin`. The password is in `~/airflow/simple_auth_manager_passwords.json.generated`.

## Screenshots

### DAG 1
![DAG 1 graph](screenshots/dag1_graph.png)
![DAG 1 successful run](screenshots/dag1_success.png)

### DAG 2
![DAG 2 graph](screenshots/dag2_graph.png)
![DAG 2 successful run](screenshots/dag2_success.png)

### DAG 3
![DAG 3 graph](screenshots/dag3_graph.png)
![DAG 3 successful run](screenshots/dag3_success.png)
