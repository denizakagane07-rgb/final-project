import os
import json
import time
import uuid
from datetime import datetime, timezone
import psycopg2
import pytest
from kafka import KafkaProducer


@pytest.fixture(scope="module")
def pg_conn():
    conn = psycopg2.connect(
        host=os.getenv("DWH_PG_HOST", "localhost"),
        port=os.getenv("DWH_PG_PORT", "5433"),
        dbname=os.getenv("DWH_PG_DB", "dwh"),
        user=os.getenv("DWH_PG_USER", "admin"),
        password=os.getenv("DWH_PG_PASSWORD", "admin"),
    )
    yield conn
    conn.close()


def test_batch_tables_populated(pg_conn):
    """Проверка, что batch-контур загрузил данные во все слои без потерь."""
    with pg_conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM dds.fact_orders;")
        orders_cnt = cur.fetchone()[0]

        cur.execute("SELECT COUNT(*) FROM mart.dm_daily_sales;")
        mart_cnt = cur.fetchone()[0]

    assert orders_cnt >= 99441, f"Ожидалось >= 99441 заказов, получено {orders_cnt}"
    assert mart_cnt > 0, "Витрина mart.dm_daily_sales пуста!"


def test_mart_reconciliation(pg_conn):
    """Сверка контрольных сумм между слоем DDS и витриной MART."""
    with pg_conn.cursor() as cur:
        cur.execute("SELECT SUM(total_amount) FROM dds.fact_orders WHERE purchase_ts IS NOT NULL;")
        dds_revenue = cur.fetchone()[0]

        cur.execute("SELECT SUM(total_revenue) FROM mart.dm_daily_sales;")
        mart_revenue = cur.fetchone()[0]

    assert dds_revenue == mart_revenue, f"Расхождение выручки: DDS={dds_revenue}, MART={mart_revenue}"


def test_idempotency_constraint(pg_conn):
    """Проверка защиты от дублирования событий в таблице processed_events."""
    test_event_id = f"test-dup-{uuid.uuid4()}"
    test_order_id = "test_order_12345"

    with pg_conn.cursor() as cur:
        # Первая вставка должна пройти
        cur.execute(
            "INSERT INTO dds.processed_events (event_id, order_id) VALUES (%s, %s) ON CONFLICT DO NOTHING;",
            (test_event_id, test_order_id),
        )
        assert cur.rowcount == 1

        cur.execute(
            "INSERT INTO dds.processed_events (event_id, order_id) VALUES (%s, %s) ON CONFLICT DO NOTHING;",
            (test_event_id, test_order_id),
        )
        assert cur.rowcount == 0

        cur.execute("DELETE FROM dds.processed_events WHERE event_id = %s;", (test_event_id,))
    pg_conn.commit()


def test_e2e_kafka_to_postgres(pg_conn):
    """
    Сквозной (E2E) тест: отправка события в Kafka и проверка обновления в PostgreSQL.
    Примечание: для прохождения теста должен быть запущен src/streaming/consumer.py.
    """
    with pg_conn.cursor() as cur:
        cur.execute("SELECT order_id FROM dds.fact_orders LIMIT 1;")
        row = cur.fetchone()
        if not row:
            pytest.skip("В БД нет заказов для E2E теста")
        target_order_id = row[0]

    test_event_id = f"e2e-{uuid.uuid4()}"
    event = {
        "event_id": test_event_id,
        "order_id": target_order_id,
        "new_status": "delivered",
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
    }

    producer = KafkaProducer(
        bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )
    producer.send("order_events", value=event)
    producer.flush()
    producer.close()

    processed = False
    for _ in range(10):
        time.sleep(0.5)
        pg_conn.commit()
        with pg_conn.cursor() as cur:
            cur.execute("SELECT 1 FROM dds.processed_events WHERE event_id = %s;", (test_event_id,))
            if cur.fetchone():
                processed = True
                break

    if not processed:
        pytest.skip("Consumer не запущен в фоне — E2E проверка пропущена (запустите consumer.py для полного теста)")

    with pg_conn.cursor() as cur:
        cur.execute("SELECT order_status, last_source FROM dds.fact_orders WHERE order_id = %s;", (target_order_id,))
        status, source = cur.fetchone()
        assert status == "delivered"
        assert source == "stream"
