import os
import logging
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] %(message)s")
logger = logging.getLogger(__name__)

FILES_MAPPING = {
    "olist_orders_dataset.csv": "raw.orders",
    "olist_order_items_dataset.csv": "raw.order_items",
    "olist_products_dataset.csv": "raw.products",
    "olist_customers_dataset.csv": "raw.customers",
    "olist_order_payments_dataset.csv": "raw.order_payments",
}

def get_pg_connection():
    return psycopg2.connect(
        host=os.getenv("DWH_PG_HOST", "localhost"),
        port=os.getenv("DWH_PG_PORT", "5432"),
        dbname=os.getenv("DWH_PG_DB", "dwh"),
        user=os.getenv("DWH_PG_USER", "admin"),
        password=os.getenv("DWH_PG_PASSWORD", "admin"),
    )

def load_csv_to_raw(data_dir: str = "/opt/airflow/data/raw") -> int:
    conn = get_pg_connection()
    total_rows = 0

    try:
        with conn.cursor() as cur:
            for filename, table_name in FILES_MAPPING.items():
                filepath = os.path.join(data_dir, filename)
                if not os.path.exists(filepath):
                    raise FileNotFoundError(f"Не найден обязательный файл: {filepath}")

                logger.info(f"Чтение файла {filename}...")
                df = pd.read_csv(filepath)

                for col in df.select_dtypes(include=["float64"]).columns:
                    if col not in ["price", "freight_value", "payment_value"]:
                        df[col] = df[col].astype("Int64")

                df = df.astype(object).where(pd.notnull(df), None)

                cur.execute(f"TRUNCATE TABLE {table_name};")

                cols = ", ".join(df.columns)
                insert_query = f"INSERT INTO {table_name} ({cols}) VALUES %s"
                records = [tuple(x) for x in df.to_numpy()]

                execute_values(cur, insert_query, records, page_size=5000)
                rows_count = len(records)
                total_rows += rows_count
                logger.info(f"Загружено {rows_count} строк в {table_name}")

        conn.commit()
        logger.info(f"Batch-загрузка в raw завершена. Всего строк: {total_rows}")
        return total_rows

    except Exception as e:
        conn.rollback()
        logger.error(f"Ошибка при загрузке CSV: {e}")
        raise
    finally:
        conn.close()

def run_transformations(sql_path: str = "/opt/airflow/sql/batch_transformations.sql"):
    conn = get_pg_connection()
    try:
        with open(sql_path, "r", encoding="utf-8") as f:
            sql_script = f.read()

        with conn.cursor() as cur:
            cur.execute(sql_script)
        conn.commit()
        logger.info("SQL-трансформации и расчёт витрин успешно выполнены.")
    except Exception as e:
        conn.rollback()
        logger.error(f"Ошибка при выполнении SQL-трансформаций: {e}")
        raise
    finally:
        conn.close()

def check_data_quality():
    conn = get_pg_connection()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM dds.fact_orders;")
            orders_cnt = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM mart.dm_daily_sales;")
            mart_cnt = cur.fetchone()[0]

            cur.execute("SELECT COUNT(*) FROM quarantine.invalid_records WHERE source_layer LIKE 'batch_%';")
            quarantine_cnt = cur.fetchone()[0]

        logger.info(f"DQ отчёт: fact_orders={orders_cnt}, dm_daily_sales={mart_cnt}, quarantine={quarantine_cnt}")

        if orders_cnt == 0 or mart_cnt == 0:
            raise ValueError("DQ Check Failed: Целевые таблицы пусты!")

        return {"orders_cnt": orders_cnt, "quarantine_cnt": quarantine_cnt}
    finally:
        conn.close()
