import os
import json
import time
import uuid
import random
import logging
from datetime import datetime, timezone
import psycopg2
from kafka import KafkaProducer

logging.basicConfig(level=logging.INFO, format="%(asctime)s [%(levelname)s] [PRODUCER] %(message)s")
logger = logging.getLogger(__name__)

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
TOPIC_NAME = os.getenv("KAFKA_TOPIC", "order_events")

VALID_STATUSES = ["approved", "processing", "shipped", "delivered", "canceled"]

def fetch_sample_order_ids(limit: int = 500) -> list[str]:
    """Берёт реальные order_id из DWH, чтобы события обновляли существующие заказы."""
    conn = psycopg2.connect(
        host=os.getenv("DWH_PG_HOST", "localhost"),
        port=os.getenv("DWH_PG_PORT", "5433"),
        dbname=os.getenv("DWH_PG_DB", "dwh"),
        user=os.getenv("DWH_PG_USER", "admin"),
        password=os.getenv("DWH_PG_PASSWORD", "admin"),
    )
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT order_id FROM dds.fact_orders LIMIT %s;", (limit,))
            rows = cur.fetchall()
            return [r[0] for r in rows]
    finally:
        conn.close()

def run_producer(interval_sec: float = 1.0):
    order_ids = fetch_sample_order_ids()
    if not order_ids:
        logger.warning("В dds.fact_orders нет заказов. Будут сгенерированы тестовые ID.")
        order_ids = [uuid.uuid4().hex for _ in range(50)]

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )

    logger.info(f"Producer запущен. Отправка событий в топик '{TOPIC_NAME}' ({KAFKA_BOOTSTRAP})...")
    last_valid_event = None
    counter = 0

    try:
        while True:
            counter += 1

            if counter % 10 == 0 and last_valid_event is not None:
                event = last_valid_event.copy()
                logger.warning(f"Отправка ДУБЛИКАТА event_id={event['event_id']}")

            elif counter % 7 == 0:
                event = {
                    "event_id": str(uuid.uuid4()),
                    "order_id": random.choice(order_ids),
                    "new_status": "UNKNOWN_BROKEN_STATUS",
                    "event_timestamp": datetime.now(timezone.utc).isoformat(),
                }
                logger.warning(f"Отправка НЕКОРРЕКТНОГО события event_id={event['event_id']}")

            else:
                event = {
                    "event_id": str(uuid.uuid4()),
                    "order_id": random.choice(order_ids),
                    "new_status": random.choice(VALID_STATUSES),
                    "event_timestamp": datetime.now(timezone.utc).isoformat(),
                }
                last_valid_event = event
                logger.info(f"Отправлено: order_id={event['order_id']} -> {event['new_status']} (event_id={event['event_id']})")

            producer.send(TOPIC_NAME, value=event)
            producer.flush()
            time.sleep(interval_sec)

    except KeyboardInterrupt:
        logger.info("Остановка Producer по команде пользователя.")
    finally:
        producer.close()

if __name__ == "__main__":
    run_producer(interval_sec=1.0)
