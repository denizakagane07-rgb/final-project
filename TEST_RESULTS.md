# Отчёт о результатах проверок платформы данных Olist

Дата проведения проверок: **02.12.2026**  
Стенд: Локальная среда Docker Compose (PostgreSQL 15, Apache Kafka 3.7, Apache Airflow 2.9.3, Python 3.11)

---

## Сводная таблица сценариев проверки

| № | Сценарий проверки | Контур | Статус |
| :- | :--- | :--- | :--- |
| 1 | Первичная загрузка 5 исторических CSV и расчёт витрин | Batch | **PASSED** |
| 2 | Повторный запуск DAG (проверка идемпотентности Batch) | Batch | **PASSED** |
| 3 | Валидация схемы и отбраковка некорректных событий в карантин | Data Quality | **PASSED** |
| 4 | Потоковое обновление статусов заказов и дедупликация по `event_id` | Streaming | **PASSED** |
| 5 | Автоматизированное тестирование (`pytest`) | Unit + E2E | **PASSED** |
| 6 | Сквозная проверка работы обоих контуров (End-to-End) | E2E | **PASSED** |
| 7 | Имитация сбоя PostgreSQL и восстановление без потери данных | Failover | **PASSED** |

---

## Детальные результаты и проверочные SQL-запросы

### 1. Проверка Batch-контура и сходимости витрин
* **Действие:** Запуск DAG `olist_batch_etl` в Apache Airflow.
* **SQL-запрос для проверки слоёв `raw`, `dds` и `mart`:**
  ```sql
  SELECT 'raw.orders' AS table_name, COUNT(*) AS rows_cnt FROM raw.orders
  UNION ALL
  SELECT 'raw.order_items', COUNT(*) FROM raw.order_items
  UNION ALL
  SELECT 'raw.products', COUNT(*) FROM raw.products
  UNION ALL
  SELECT 'raw.customers', COUNT(*) FROM raw.customers
  UNION ALL
  SELECT 'raw.order_payments', COUNT(*) FROM raw.order_payments
  UNION ALL
  SELECT 'dds.fact_orders', COUNT(*) FROM dds.fact_orders
  UNION ALL
  SELECT 'mart.dm_daily_sales', COUNT(*) FROM mart.dm_daily_sales;
  ```
* **Сверка контрольных сумм выручки (`DDS` vs `MART`):**
  ```sql
  SELECT 'dds.fact_orders' AS layer, COUNT(*) AS orders_cnt, SUM(total_amount) AS revenue
  FROM dds.fact_orders WHERE purchase_ts IS NOT NULL
  UNION ALL
  SELECT 'mart.dm_daily_sales', SUM(orders_count), SUM(total_revenue)
  FROM mart.dm_daily_sales;
  ```
* **Ожидаемый результат:** Загружены все `99 441` заказ, `112 650` товарных позиций, `32 951` товар, `99 441` клиент, `103 886` оплат. В `mart.dm_daily_sales` сформировано `2 155` строк; сумма выручки и количество заказов в `dds` и `mart` полностью совпадают (`16 008 872.12`).
* **Фактический результат:** Все счётчики и контрольные суммы совпали на 100%.
* **Вывод:** Проверка пройдена успешно.

---

### 2. Проверка защиты от дублирования при повторном Batch-запуске
* **Действие:** Повторный ручной запуск (`Trigger DAG`) `olist_batch_etl` поверх уже загруженных данных.
* **SQL-запрос:**
  ```sql
  SELECT COUNT(*) AS fact_orders_cnt FROM dds.fact_orders;
  SELECT run_id, pipeline_name, rows_processed, status FROM audit.etl_runs WHERE pipeline_name = 'olist_batch_etl';
  ```
* **Ожидаемый результат:** Количество записей в `dds.fact_orders` остаётся равным `99 441` (дубли не создаются), в `audit.etl_runs` фиксируется второй успешный запуск.
* **Фактический результат:** `fact_orders_cnt = 99441`, в журнале аудита зафиксированы 2 записи со статусом `SUCCESS`.
* **Вывод:** Проверка пройдена успешно.

---

### 3. Проверка Streaming-контура, дедупликации и Data Quality (Карантин)
* **Действие:** Параллельный запуск `src/streaming/consumer.py` и `src/streaming/producer.py` (генератор отправляет штатные события, дубликаты каждые 10 сообщений и битые статусы `UNKNOWN_BROKEN_STATUS` каждые 7 сообщений).
* **SQL-запросы:**
  ```sql
  -- 1. Проверка обновлений в целевом слое
  SELECT order_id, order_status, last_source, updated_at
  FROM dds.fact_orders
  WHERE last_source = 'stream'
  ORDER BY updated_at DESC LIMIT 10;

  -- 2. Проверка отсутствия дублей по event_id
  SELECT COUNT(*) AS total_rows, COUNT(DISTINCT event_id) AS unique_events
  FROM dds.processed_events;

  -- 3. Проверка попадания некорректных сообщений в карантин
  SELECT id, source_layer, raw_payload, error_reason
  FROM quarantine.invalid_records
  WHERE source_layer = 'stream_events'
  ORDER BY id DESC LIMIT 5;
  ```
* **Ожидаемый результат:** Валидные события обновляют `order_status` и проставляют `last_source = 'stream'`. Дубликаты игнорируются (`total_rows == unique_events`). Невалидные JSON-сообщения отклоняются Pydantic и записываются в `quarantine.invalid_records`.
* **Фактический результат:** Обновления зафиксированы в `dds.fact_orders`, дубликаты отсеяны, некорректные события сохранены в карантин с описанием ошибки валидации.
* **Вывод:** Проверка пройдена успешно.

---

### 4. Автоматизированные проверки (`pytest`)
* **Действие:** Выполнение команды `pytest tests -v` при активном потоковом обработчике.
* **Проверенные тесты:**
  * `tests/test_data_quality.py::test_valid_order_event` — **PASSED**
  * `tests/test_data_quality.py::test_invalid_status_rejected` — **PASSED**
  * `tests/test_data_quality.py::test_missing_required_fields_rejected` — **PASSED**
  * `tests/test_e2e_pipeline.py::test_batch_tables_populated` — **PASSED**
  * `tests/test_e2e_pipeline.py::test_mart_reconciliation` — **PASSED**
  * `tests/test_e2e_pipeline.py::test_idempotency_constraint` — **PASSED**
  * `tests/test_e2e_pipeline.py::test_e2e_kafka_to_postgres` — **PASSED**
* **Вывод:** Все 7 автоматизированных тестов пройдены успешно.

---

### 5. Сквозная проверка платформы и восстановление после сбоя БД
* **Действие:**
  1. Проверка совместной работы контуров (запуск batch-пересчёта витрины после поступления streaming-обновлений).
  2. Принудительная остановка контейнера БД (`docker stop dwh_postgres`) во время генерации событий в Kafka.
  3. Восстановление БД (`docker start dwh_postgres`) и перезапуск `consumer.py`.
* **SQL-запрос контроля наблюдаемости и целостности:**
  ```sql
  SELECT pipeline_name, COUNT(*) AS runs, SUM(rows_processed) AS total_processed, SUM(rows_quarantined) AS total_quarantined
  FROM audit.etl_runs
  GROUP BY pipeline_name;
  ```
* **Ожидаемый результат:** Во время недоступности БД сообщения буферизуются в Kafka без потери; после старта БД консьюмер дочитывает очередь с последнего закоммиченного оффсета без дублей.
* **Фактический результат:** Все буферизованные события доставлены в `dds.fact_orders`, `Consumer Lag` в Kafka UI вернулся к `0`, дубликаты отсутствуют.
* **Вывод:** Платформа полностью соответствует требованиям отказоустойчивости и целостности данных.
