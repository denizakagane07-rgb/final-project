import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, "/opt/airflow/src")

from batch.loader import (
    get_pg_connection,
    load_csv_to_raw,
    run_transformations,
    check_data_quality,
)

def start_audit(**context):
    conn = get_pg_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO audit.etl_runs (pipeline_name, start_time, status)
            VALUES ('olist_batch_etl', NOW(), 'RUNNING')
            RETURNING run_id;
            """
        )
        run_id = cur.fetchone()[0]
    conn.commit()
    conn.close()
    context["ti"].xcom_push(key="audit_run_id", value=run_id)

def finish_audit_success(**context):
    ti = context["ti"]
    run_id = ti.xcom_pull(task_ids="start_audit", key="audit_run_id")
    dq_stats = ti.xcom_pull(task_ids="dq_check_mart") or {}

    conn = get_pg_connection()
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE audit.etl_runs
            SET end_time = NOW(),
                status = 'SUCCESS',
                rows_processed = %s,
                rows_quarantined = %s
            WHERE run_id = %s;
            """,
            (dq_stats.get("orders_cnt", 0), dq_stats.get("quarantine_cnt", 0), run_id),
        )
    conn.commit()
    conn.close()

def handle_failure(context):
    ti = context["ti"]
    run_id = ti.xcom_pull(task_ids="start_audit", key="audit_run_id")
    err_msg = str(context.get("exception", "Unknown error"))[:500]
    if run_id:
        conn = get_pg_connection()
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE audit.etl_runs
                SET end_time = NOW(), status = 'FAILED', error_message = %s
                WHERE run_id = %s;
                """,
                (err_msg, run_id),
            )
        conn.commit()
        conn.close()

default_args = {
    "owner": "data_engineer",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
    "on_failure_callback": handle_failure,
}

with DAG(
    dag_id="olist_batch_etl",
    default_args=default_args,
    description="Batch ETL контур для загрузки и обработки исторических данных Olist",
    schedule_interval="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["olist", "batch", "dwh"],
) as dag:

    t_start_audit = PythonOperator(
        task_id="start_audit",
        python_callable=start_audit,
    )

    t_load_raw = PythonOperator(
        task_id="load_csv_to_raw",
        python_callable=load_csv_to_raw,
    )

    t_transform = PythonOperator(
        task_id="transform_to_dds_and_mart",
        python_callable=run_transformations,
    )

    t_dq_check = PythonOperator(
        task_id="dq_check_mart",
        python_callable=check_data_quality,
    )

    t_finish_audit = PythonOperator(
        task_id="finish_audit",
        python_callable=finish_audit_success,
    )

    t_start_audit >> t_load_raw >> t_transform >> t_dq_check >> t_finish_audit
