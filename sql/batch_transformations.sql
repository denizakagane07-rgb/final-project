-- =========================================================
-- 1. DATA QUALITY: Отсеиваем некорректные записи в карантин
-- =========================================================
INSERT INTO quarantine.invalid_records (source_layer, raw_payload, error_reason)
SELECT
    'batch_order_items',
    row_to_json(t)::text,
    'Negative or null price/freight_value'
FROM raw.order_items t
WHERE price < 0 OR freight_value < 0 OR order_id IS NULL;

INSERT INTO quarantine.invalid_records (source_layer, raw_payload, error_reason)
SELECT
    'batch_orders',
    row_to_json(t)::text,
    'Missing order_id or customer_id'
FROM raw.orders t
WHERE order_id IS NULL OR customer_id IS NULL;

-- =========================================================
-- 2. ЗАГРУЗКА СПРАВОЧНИКОВ В DDS (UPSERT)
-- =========================================================
INSERT INTO dds.dim_customers (customer_id, customer_unique_id, city, state, updated_at)
SELECT DISTINCT ON (customer_id)
    customer_id,
    customer_unique_id,
    customer_city,
    customer_state,
    NOW()
FROM raw.customers
WHERE customer_id IS NOT NULL
ON CONFLICT (customer_id) DO UPDATE SET
    customer_unique_id = EXCLUDED.customer_unique_id,
    city = EXCLUDED.city,
    state = EXCLUDED.state,
    updated_at = NOW();

INSERT INTO dds.dim_products (product_id, category_name, weight_g, updated_at)
SELECT DISTINCT ON (product_id)
    product_id,
    COALESCE(product_category_name, 'unknown'),
    product_weight_g,
    NOW()
FROM raw.products
WHERE product_id IS NOT NULL
ON CONFLICT (product_id) DO UPDATE SET
    category_name = EXCLUDED.category_name,
    weight_g = EXCLUDED.weight_g,
    updated_at = NOW();

-- =========================================================
-- 3. СБОРКА ТАБЛИЦЫ ФАКТОВ ЗАКАЗОВ (DDS.FACT_ORDERS)
-- =========================================================
WITH items_agg AS (
    SELECT
        order_id,
        COUNT(*) AS total_items,
        SUM(price + freight_value) AS items_amount
    FROM raw.order_items
    WHERE price >= 0 AND freight_value >= 0 AND order_id IS NOT NULL
    GROUP BY order_id
),
payments_agg AS (
    SELECT
        order_id,
        SUM(payment_value) AS paid_amount
    FROM raw.order_payments
    WHERE payment_value >= 0 AND order_id IS NOT NULL
    GROUP BY order_id
)
INSERT INTO dds.fact_orders (
    order_id, customer_id, order_status, purchase_ts, delivered_ts,
    total_items, total_amount, last_source, updated_at
)
SELECT
    o.order_id,
    o.customer_id,
    o.order_status,
    o.order_purchase_timestamp,
    o.order_delivered_customer_date,
    COALESCE(i.total_items, 0),
    COALESCE(p.paid_amount, i.items_amount, 0),
    'batch',
    NOW()
FROM raw.orders o
LEFT JOIN items_agg i ON o.order_id = i.order_id
LEFT JOIN payments_agg p ON o.order_id = p.order_id
WHERE o.order_id IS NOT NULL AND o.customer_id IS NOT NULL
ON CONFLICT (order_id) DO UPDATE SET
    -- Не перезаписываем статус, если streaming уже обновил его более свежими данными
    order_status = CASE
        WHEN dds.fact_orders.last_source = 'stream' THEN dds.fact_orders.order_status
        ELSE EXCLUDED.order_status
    END,
    total_items = EXCLUDED.total_items,
    total_amount = EXCLUDED.total_amount,
    updated_at = NOW();

-- =========================================================
-- 4. РАСЧЁТ АНАЛИТИЧЕСКОЙ ВИТРИНЫ (MART.DM_DAILY_SALES)
-- =========================================================
INSERT INTO mart.dm_daily_sales (
    sales_date, order_status, orders_count, total_revenue, avg_check, calculated_at
)
SELECT
    DATE(purchase_ts) AS sales_date,
    order_status,
    COUNT(order_id) AS orders_count,
    SUM(total_amount) AS total_revenue,
    ROUND(AVG(total_amount), 2) AS avg_check,
    NOW()
FROM dds.fact_orders
WHERE purchase_ts IS NOT NULL
GROUP BY DATE(purchase_ts), order_status
ON CONFLICT (sales_date, order_status) DO UPDATE SET
    orders_count = EXCLUDED.orders_count,
    total_revenue = EXCLUDED.total_revenue,
    avg_check = EXCLUDED.avg_check,
    calculated_at = NOW();
