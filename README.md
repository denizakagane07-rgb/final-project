# Платформа обработки данных интернет-магазина (Olist E-Commerce)

Единая гибридная платформа обработки данных (Lambda-архитектура) с **batch-** и **streaming-контурами**, построенная на базе исторического датасета [Brazilian E-Commerce Public Dataset by Olist](https://kaggle.com).

## Технологический стек и версии
* **Оркестрация Batch:** Apache Airflow `2.9.3` (Python `3.11`, `LocalExecutor`)
* **Брокер сообщений:** Apache Kafka `3.7.0` (режим KRaft без Zookeeper) + Kafka UI
* **Хранилище данных (DWH):** PostgreSQL `15` (слои `raw`, `dds`, `mart`, `quarantine`, `audit`)
* **Потоковая обработка и генератор:** Python `3.11+`, `kafka-python-ng`, `pydantic`, `psycopg2`
* **Инфраструктура и тестирование:** Docker, Docker Compose, `pytest`


## Структура репозитория

```text
├── airflow/
│   └── dags/
│       └── olist_batch_dag.py       # DAG оркестрации batch-контура
├── data/
│   └── raw/                         # Директория для 5 исходных CSV-файлов Olist
├── docs/
│   └── TEST_RESULTS.md              # Протокол и результаты проверок (Batch, Stream, DQ, E2E)
├── sql/
│   ├── init_postgres.sql            # DDL создания БД, схем и таблиц всех слоёв
│   └── batch_transformations.sql    # SQL-трансформации из raw в dds/mart и DQ-правила
├── src/
│   ├── batch/
│   │   └── loader.py                # Загрузка CSV (NaN -> NULL) и запуск SQL-сборки
│   └── streaming/
│       ├── producer.py              # Генератор событий смены статусов (с тестами дублей и DQ)
│       └── consumer.py              # Потоковый обработчик (валидация, дедупликация, запись в DWH)
├── tests/
│   ├── test_data_quality.py         # Юнит-тесты Pydantic-валидации и правил DQ
│   └── test_e2e_pipeline.py         # Интеграционные и сквозные E2E-тесты (Kafka -> Postgres)
├── docker-compose.yml               # Инфраструктура (PostgreSQL, Kafka, Kafka UI, Airflow)
├── pytest.ini                       # Конфигурация запуска тестов
├── requirements.txt                 # Python-зависимости для локального запуска и тестов
├── README.md                        # Инструкция по развёртыванию и эксплуатации
└── RUNBOOK.md                       # Регламент штатной работы, диагностики и восстановления после сбоев
```

---

## Развёртывание и запуск

### 1. Подготовка данных и инфраструктуры
1. Скачайте датасет Olist с Kaggle и поместите 5 CSV-файлов в папку `data/raw/`:
   * `olist_orders_dataset.csv`
   * `olist_order_items_dataset.csv`
   * `olist_products_dataset.csv`
   * `olist_customers_dataset.csv`
   * `olist_order_payments_dataset.csv`
2. Запустите контейнеры инфраструктуры:
   ```bash
   docker compose up -d
   ```
3. Дождитесь инициализации сервисов (30–40 секунд). Веб-интерфейсы будут доступны по адресам:
   * **Airflow UI:** `http://localhost:8080` (логин/пароль: `admin` / `admin`)
   * **Kafka UI:** `http://localhost:8085`
   * **PostgreSQL DWH:** `localhost:5433`, база `dwh` (логин/пароль: `admin` / `admin`)

### 2. Установка зависимостей Python
Создайте виртуальное окружение и установите библиотеки:
```bash
python -m venv venv
# Windows PowerShell:
.\venv\Scripts\Activate.ps1
# Linux/macOS:
# source venv/bin/activate

pip install -r requirements.txt
```

### 3. Запуск Batch-контура
1. Откройте Airflow UI (`http://localhost:8080`).
2. Активируйте переключатель слева от DAG **`olist_batch_etl`**.
3. Нажмите **Trigger DAG** (кнопка Play).
4. **Ожидаемый результат:** Все 5 задач (`start_audit` -> `load_csv_to_raw` -> `transform_to_dds_and_mart` -> `dq_check_mart` -> `finish_audit`) завершатся со статусом `SUCCESS`. В `dds.fact_orders` загрузится `99 441` заказ, в `mart.dm_daily_sales` — `2 155` агрегированных записей.

### 4. Запуск Streaming-контура
Запустите обработчик и генератор в двух отдельных окнах терминала (с активированным `venv`):
* **Терминал 1 (Обработчик):**
  ```bash
  python src/streaming/consumer.py
  ```
* **Терминал 2 (Генератор событий):**
  ```bash
  python src/streaming/producer.py
  ```
* **Ожидаемый результат:** Каждую секунду генератор отправляет события смены статуса заказов (включая тестовые дубликаты каждые 10 сообщений и некорректные статусы каждые 7 сообщений). Консьюмер обновляет записи в `dds.fact_orders` (`last_source = 'stream'`), игнорирует дубли по `event_id` и записывает брак в `quarantine.invalid_records`.

---

## Запуск проверок

### Автоматизированные тесты (`pytest`)
При запущенном `consumer.py` (для прохождения сквозного E2E-теста) выполните:
```bash
pytest tests -v
```

### SQL-проверки состояния DWH
Подключитесь к PostgreSQL (`localhost:5433`, база `dwh`) и выполните сводный запрос:
```sql
SELECT '1. Batch -> DDS (всего заказов)' AS metric, COUNT(*) AS value FROM dds.fact_orders
UNION ALL
SELECT '2. Stream -> DDS (обновлено из потока)', COUNT(*) FROM dds.fact_orders WHERE last_source = 'stream'
UNION ALL
SELECT '3. Stream -> Уникальных event_id', COUNT(*) FROM dds.processed_events
UNION ALL
SELECT '4. Quarantine -> Отбраковано записей', COUNT(*) FROM quarantine.invalid_records
UNION ALL
SELECT '5. Audit -> Запусков конвейеров', COUNT(*) FROM audit.etl_runs;
```

---

## Очистка и повторный запуск
Для полного сброса состояния БД и топиков Kafka с переинициализацией схемы:
```bash
docker compose down -v
docker compose up -d
```
Для проверки идемпотентности без удаления данных достаточно повторно нажать **Trigger DAG** в Airflow — количество строк в `dds.fact_orders` и `mart.dm_daily_sales` не изменится.
