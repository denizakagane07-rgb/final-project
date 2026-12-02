import os
import json
import logging
from datetime import datetime
from typing import Literal
import psycopg2
from pydantic import BaseModel, ValidationError, Field
from kafka import KafkaConsumer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] [CONSUMER] %(message)s")
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "order_events")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "olist_stream_processor_group")

class OrderEvent(BaseModel):
    event_id: str = Field(..., min_length=10)
    order_id: str = Field(..., min_length=10)
    new_status: Literal["approved", "processing", "shipped", "delivered", "canceled"]
    event_timestamp: datetime

def get_pg_connection():
    return psycopg2.connect(
        host=os.getenv("DWH_PG_HOST", "localhost"),
        port=os.getenv("DWH_PG_PORT", "5433"),
        dbname=os.getenv("DWH_PG_DB", "dwh"),
        user=os.getenv("DWH_PG_USER", "admin"),
        password=os.getenv("DWH_PG_PASSWORD", "admin"),
    )

def send_to_quarantine(conn, raw_payload: str, reason: str):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO quarantine.invalid_records (source_layer, raw_payload, error_reason)
            VALUES ('stream_events', %s, %s);
            """,
            (raw_payload, reason),
        )
    conn.commit()

def log_audit_batch(conn, start_ts: datetime, processed: int, quarantined: int):
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO audit.etl_runs (
                pipeline_name, start_time, end_time, rows_processed, rows_quarantined, status
            )
            VALUES ('olist_streaming_consumer', %s, NOW(), %s, %s, 'SUCCESS');
            """,
            (start_ts, processed, quarantined),
        )
    conn.commit()

def run_consumer():
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_BOOTSTRAP,
        group_id=GROUP_ID,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        value_deserializer=lambda m: m.decode("utf-8"),
    )

    conn = get_pg_connection()
    logger.info(f"Consumer запущен. Чтение из топика '{TOPIC_NAME}'...")

    batch_start = datetime.now()
    processed_cnt = 0
    quarantined_cnt = 0

    try:
        for message in consumer:
            raw_str = message.value

            try:
                data = json.loads(raw_str)
                event = OrderEvent(**data)
            except (json.JSONDecodeError, ValidationError) as e:
                logger.warning(f"Отбраковано сообщение (offset={message.offset}): {e}")
                send_to_quarantine(conn, raw_str, str(e)[:500])
                consumer.commit()
                quarantined_cnt += 1
                continue

            # 2. Транзакционная обработка с защитой от дублей (Idempotency)
            try:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        INSERT INTO dds.processed_events (event_id, order_id)
                        VALUES (%s, %s)
                        ON CONFLICT (event_id) DO NOTHING;
                        """,
                        (event.event_id, event.order_id),
                    )

                    if cur.rowcount == 0:
                        logger.info(f"ДУБЛИКАТ проигнорирован: event_id={event.event_id}")
                    else:
                        cur.execute(
                            """
                            UPDATE dds.fact_orders
                            SET order_status = %s,
                                delivered_ts = CASE WHEN %s = 'delivered' THEN %s ELSE delivered_ts END,
                                last_source = 'stream',
                                updated_at = NOW()
                            WHERE order_id = %s;
                            """,
                            (event.new_status, event.new_status, event.event_timestamp, event.order_id),
                        )
                        logger.info(
                            f"Обновлён заказ {event.order_id} -> статус '{event.new_status}' (event_id={event.event_id})"
                        )
                        processed_cnt += 1

                conn.commit()
                consumer.commit()

                if (processed_cnt + quarantined_cnt) >= 10:
                    log_audit_batch(conn, batch_start, processed_cnt, quarantined_cnt)
                    batch_start = datetime.now()
                    processed_cnt = 0
                    quarantined_cnt = 0

            except Exception as db_err:
                conn.rollback()
                logger.error(f"Критическая ошибка БД при обработке offset={message.offset}: {db_err}")
                raise

    except KeyboardInterrupt:
        logger.info("Остановка Consumer по команде пользователя.")
    finally:
        consumer.close()
        conn.close()

if __name__ == "__main__":
    run_consumer()
