CREATE DATABASE airflow;

\c dwh;

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS dds;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS quarantine;
CREATE SCHEMA IF NOT EXISTS audit;

-- ==========================================
-- СЛОЙ RAW (Сырые данные из CSV Olist)
-- ==========================================
CREATE TABLE IF NOT EXISTS raw.orders (
    order_id VARCHAR(64),
    customer_id VARCHAR(64),
    order_status VARCHAR(32),
    order_purchase_timestamp TIMESTAMP,
    order_approved_at TIMESTAMP,
    order_delivered_carrier_date TIMESTAMP,
    order_delivered_customer_date TIMESTAMP,
    order_estimated_delivery_date TIMESTAMP
);

CREATE TABLE IF NOT EXISTS raw.order_items (
    order_id VARCHAR(64),
    order_item_id INT,
    product_id VARCHAR(64),
    seller_id VARCHAR(64),
    shipping_limit_date TIMESTAMP,
    price NUMERIC(10, 2),
    freight_value NUMERIC(10, 2)
);

CREATE TABLE IF NOT EXISTS raw.products (
    product_id VARCHAR(64),
    product_category_name VARCHAR(128),
    product_name_lenght INT,
    product_description_lenght INT,
    product_photos_qty INT,
    product_weight_g INT,
    product_length_cm INT,
    product_height_cm INT,
    product_width_cm INT
);

CREATE TABLE IF NOT EXISTS raw.customers (
    customer_id VARCHAR(64),
    customer_unique_id VARCHAR(64),
    customer_zip_code_prefix VARCHAR(16),
    customer_city VARCHAR(128),
    customer_state VARCHAR(8)
);

CREATE TABLE IF NOT EXISTS raw.order_payments (
    order_id VARCHAR(64),
    payment_sequential INT,
    payment_type VARCHAR(32),
    payment_installments INT,
    payment_value NUMERIC(10, 2)
);

-- ==========================================
-- СЛОЙ DDS (Детальный целевой слой + дедупликация)
-- ==========================================
CREATE TABLE IF NOT EXISTS dds.dim_customers (
    customer_id VARCHAR(64) PRIMARY KEY,
    customer_unique_id VARCHAR(64),
    city VARCHAR(128),
    state VARCHAR(8),
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dds.dim_products (
    product_id VARCHAR(64) PRIMARY KEY,
    category_name VARCHAR(128),
    weight_g INT,
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dds.fact_orders (
    order_id VARCHAR(64) PRIMARY KEY,
    customer_id VARCHAR(64),
    order_status VARCHAR(32),
    purchase_ts TIMESTAMP,
    delivered_ts TIMESTAMP,
    total_items INT DEFAULT 0,
    total_amount NUMERIC(12, 2) DEFAULT 0,
    last_source VARCHAR(16), -- 'batch' или 'stream'
    updated_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dds.processed_events (
    event_id VARCHAR(64) PRIMARY KEY,
    order_id VARCHAR(64),
    processed_at TIMESTAMP DEFAULT NOW()
);

-- ==========================================
-- СЛОЙ MART (Аналитические витрины)
-- ==========================================
CREATE TABLE IF NOT EXISTS mart.dm_daily_sales (
    sales_date DATE,
    order_status VARCHAR(32),
    orders_count INT,
    total_revenue NUMERIC(14, 2),
    avg_check NUMERIC(10, 2),
    calculated_at TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (sales_date, order_status)
);

-- ==========================================
-- КАРАНТИН И НАБЛЮДАЕМОСТЬ (DQ & Audit)
-- ==========================================
CREATE TABLE IF NOT EXISTS quarantine.invalid_records (
    id SERIAL PRIMARY KEY,
    source_layer VARCHAR(32),
    raw_payload TEXT,
    error_reason TEXT,
    created_at TIMESTAMP DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit.etl_runs (
    run_id SERIAL PRIMARY KEY,
    pipeline_name VARCHAR(64),
    start_time TIMESTAMP,
    end_time TIMESTAMP,
    rows_processed INT DEFAULT 0,
    rows_quarantined INT DEFAULT 0,
    status VARCHAR(16),
    error_message TEXT
);
