# RUNBOOK: Эксплуатация, диагностика и восстановление платформы

Документ описывает регламент штатной работы, мониторинга, действий при нештатных ситуациях и восстановления работоспособности платформы обработки данных Olist.

---

## 1. Штатный запуск и остановка

### Запуск платформы
1. Поднять инфраструктурные контейнеры:
   ```bash
   docker compose up -d
   ```
2. Убедиться, что все сервисы перешли в состояние `healthy` / `running`:
   ```bash
   docker compose ps
   ```
3. Запустить потоковый обработчик и генератор (в активированном `venv`):
   ```bash
   python src/streaming/consumer.py
   python src/streaming/producer.py
   ```
4. В Airflow UI (`http://localhost:8080`) убедиться, что DAG `olist_batch_etl` включён (`Unpaused`).

### Штатная остановка
1. Остановить Python-процессы (`producer.py` и `consumer.py`) комбинацией `Ctrl + C` (гарантирует корректное закрытие соединений с Kafka и БД).
2. Остановить контейнеры с сохранением данных на томах:
   ```bash
   docker compose stop
   ```

---

## 2. Проверка состояния и просмотр логов

### Проверка состояния конвейеров в БД (Наблюдаемость)
Выполнить в базе `dwh` (порт `5433`):
```sql
-- Проверка последних запусков batch и streaming
SELECT run_id, pipeline_name, start_time, end_time, rows_processed, rows_quarantined, status, error_message
FROM audit.etl_runs
ORDER BY run_id DESC
LIMIT 10;

-- Проверка последних отбракованных записей (Data Quality)
SELECT id, source_layer, error_reason, created_at
FROM quarantine.invalid_records
ORDER BY id DESC
LIMIT 10;
```

### Просмотр логов компонентов
* **Airflow Batch:** Airflow UI -> DAG `olist_batch_etl` -> клик по задаче -> вкладка **Log**.
* **Kafka и консьюмер-группы:** Kafka UI (`http://localhost:8085`) -> **Topics** -> `order_events` и **Consumers** -> `olist_stream_processor_group` (контроль параметра `Consumer Lag`).
* **Контейнеры Docker:**
  ```bash
  docker logs -f dwh_postgres
  docker logs -f dwh_kafka
  docker logs -f airflow_scheduler
  ```

---

## 3. Действия при типовых ошибках

| Симптом / Ошибка | Причина | Действие оператора |
| :--- | :--- | :--- |
| `FileNotFoundError` в задаче `load_csv_to_raw` (Airflow) | Отсутствует один из 5 CSV-файлов в `data/raw/` | Проверить наличие всех 5 файлов Olist в `data/raw/`, после чего нажать **Clear** на упавшей задаче в Airflow UI. |
| `LeaderNotAvailable` при первом старте `producer.py` / `consumer.py` | Автосоздание нового топика `order_events` в Kafka занимает 1–2 секунды | Подождать 3 секунды и перезапустить Python-скрипт. |
| Рост записей в `quarantine.invalid_records` | Источник отправляет сообщения с невалидным статусом или схемой | Проверить `error_reason` в таблице карантина. Целевой слой `dds` защищён, остановка конвейера не требуется. |
| `Consumer Lag` растёт в Kafka UI | Остановлен `consumer.py` или замедлилась запись в БД | Запустить `python src/streaming/consumer.py` и убедиться в снижении лага до `0`. |

---

## 4. Регламент сбоя и восстановления (Сценарий отказа БД PostgreSQL)

Платформа спроектирована с гарантией **отсутствия потери данных и дублирования** при временном отказе хранилища: `consumer.py` использует ручной коммит оффсетов (`enable_auto_commit=False`) строго после `COMMIT` транзакции в PostgreSQL.

### Шаг 1. Имитация сбоя
1. При активно работающих `producer.py` и `consumer.py` принудительно остановить контейнер PostgreSQL:
   ```bash
   docker stop dwh_postgres
   ```
2. **Наблюдаемое поведение:**
   * `producer.py` продолжает штатно отправлять события в Kafka (брокер принимает и буферизует сообщения на диск).
   * `consumer.py` фиксирует в консоли ошибку подключения к БД (`psycopg2.OperationalError`), откатывает незавершённую транзакцию, **не коммитит оффсет в Kafka** и завершает работу с кодом ошибки.
   * В Kafka UI (`http://localhost:8085` -> **Consumers**) фиксируется рост `Lag` (необработанные сообщения безопасно ждут в топике `order_events`).

### Шаг 2. Восстановление после сбоя
1. Восстановить работу базы данных PostgreSQL:
   ```bash
   docker start dwh_postgres
   ```
2. Дождаться готовности БД (проверка `docker ps` — статус `healthy`).
3. Перезапустить потоковый обработчик:
   ```bash
   python src/streaming/consumer.py
   ```
4. **Наблюдаемое поведение:**
   * `consumer.py` подключается к Kafka, запрашивает последний закоммиченный оффсет группы `olist_stream_processor_group` и вычитывает все накопленные за время сбоя сообщения.
   * Если часть сообщений успела записаться в БД до обрыва связи, срабатывает защита по `dds.processed_events` (`ON CONFLICT DO NOTHING`) — дубликаты исключаются.

### Шаг 3. Контроль результата после восстановления
Выполнить проверочные запросы в PostgreSQL (база `dwh`, порт `5433`):

```sql
-- 1. Убедиться, что нет дублей в обработанных событиях
SELECT COUNT(*) AS total_rows, COUNT(DISTINCT event_id) AS unique_events
FROM dds.processed_events;

-- 2. Проверить актуальность последних обновлённых заказов
SELECT order_id, order_status, last_source, updated_at
FROM dds.fact_orders
WHERE last_source = 'stream'
ORDER BY updated_at DESC
LIMIT 5;
```
**Критерий успешного восстановления:**
1. В Kafka UI `Consumer Lag` для группы `olist_stream_processor_group` равен **`0`**.
2. В таблице `dds.processed_events` значение `total_rows` строго равно `unique_events`.
3. Все события, сгенерированные во время простоя БД, отражены в `dds.fact_orders`.

---

## 5. Повторная обработка (Reprocessing)

* **Batch-контур:** В Airflow UI выбрать DAG `olist_batch_etl` -> **Trigger DAG**. Слой `raw` будет очищен (`TRUNCATE`), а `dds` и `mart` обновлены идемпотентно через `ON CONFLICT DO UPDATE` без перезаписи более свежих статусов, пришедших из streaming-контура (`last_source = 'stream'`).
* **Streaming-контур:** При необходимости перечитать топик с начала необходимо остановить `consumer.py`, очистить `dds.processed_events` и сбросить оффсет группы в Kafka UI (**Consumers** -> `olist_stream_processor_group` -> **Reset Offsets** -> `Earliest`).
