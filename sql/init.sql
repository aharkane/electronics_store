-- ==========================================================================
-- Electronics Store — Database Schema
-- ==========================================================================
-- This script runs automatically when the PostgreSQL container starts
-- for the first time (mounted in /docker-entrypoint-initdb.d/).
-- ==========================================================================

-- Products catalog (reference table)
CREATE TABLE IF NOT EXISTS products (
    product_id   VARCHAR(20) PRIMARY KEY,
    name         VARCHAR(100) NOT NULL,
    category     VARCHAR(50)  NOT NULL,
    unit_price   NUMERIC(10, 2) NOT NULL,
    created_at   TIMESTAMP DEFAULT NOW()
);

-- Customers
CREATE TABLE IF NOT EXISTS customers (
    customer_id  VARCHAR(20) PRIMARY KEY,
    first_name   VARCHAR(50) NOT NULL,
    last_name    VARCHAR(50) NOT NULL,
    email        VARCHAR(100),
    city         VARCHAR(50),
    postal_code  VARCHAR(10),
    region       VARCHAR(50),
    signup_date  DATE,
    is_premium   BOOLEAN DEFAULT FALSE,
    created_at   TIMESTAMP DEFAULT NOW()
);

-- Orders
CREATE TABLE IF NOT EXISTS orders (
    order_id             VARCHAR(30) PRIMARY KEY,
    customer_id          VARCHAR(20) REFERENCES customers(customer_id),
    order_date           TIMESTAMP NOT NULL,
    status               VARCHAR(30) NOT NULL,
    payment_method       VARCHAR(30),
    shipping_city        VARCHAR(50),
    shipping_postal_code VARCHAR(10),
    total_ttc            NUMERIC(10, 2),
    item_count           INTEGER,
    value_category       VARCHAR(20),
    processed_at         TIMESTAMP,
    created_at           TIMESTAMP DEFAULT NOW()
);

-- Order lines (detail of each order)
CREATE TABLE IF NOT EXISTS order_lines (
    order_id         VARCHAR(30) REFERENCES orders(order_id),
    line_number      INTEGER NOT NULL,
    product_id       VARCHAR(20) REFERENCES products(product_id),
    product_name     VARCHAR(100),
    category         VARCHAR(50),
    quantity         INTEGER NOT NULL,
    unit_price       NUMERIC(10, 2),
    discount_percent NUMERIC(5, 2) DEFAULT 0,
    subtotal_ht      NUMERIC(10, 2),
    discount_amount  NUMERIC(10, 2),
    total_ht         NUMERIC(10, 2),
    total_tva        NUMERIC(10, 2),
    total_ttc        NUMERIC(10, 2),
    created_at       TIMESTAMP DEFAULT NOW(),
    PRIMARY KEY (order_id, line_number)
);

-- ==========================================================================
-- USEFUL VIEWS for analytics
-- ==========================================================================

-- Revenue per day
CREATE OR REPLACE VIEW v_daily_revenue AS
SELECT
    DATE(order_date) AS order_day,
    COUNT(*)         AS total_orders,
    SUM(total_ttc)   AS revenue_ttc,
    AVG(total_ttc)   AS avg_order_value
FROM orders
WHERE status != 'annulée'
GROUP BY DATE(order_date)
ORDER BY order_day DESC;

-- Revenue per product category
CREATE OR REPLACE VIEW v_category_revenue AS
SELECT
    ol.category,
    COUNT(DISTINCT ol.order_id) AS total_orders,
    SUM(ol.quantity)            AS total_items_sold,
    SUM(ol.total_ttc)           AS revenue_ttc
FROM order_lines ol
JOIN orders o ON ol.order_id = o.order_id
WHERE o.status != 'annulée'
GROUP BY ol.category
ORDER BY revenue_ttc DESC;

-- Top customers by spending
CREATE OR REPLACE VIEW v_top_customers AS
SELECT
    c.customer_id,
    c.first_name || ' ' || c.last_name AS full_name,
    c.city,
    c.is_premium,
    COUNT(o.order_id) AS total_orders,
    SUM(o.total_ttc)  AS total_spent
FROM customers c
JOIN orders o ON c.customer_id = o.customer_id
WHERE o.status != 'annulée'
GROUP BY c.customer_id, c.first_name, c.last_name, c.city, c.is_premium
ORDER BY total_spent DESC;

-- Revenue by region
CREATE OR REPLACE VIEW v_region_revenue AS
SELECT
    c.region,
    COUNT(DISTINCT o.order_id) AS total_orders,
    SUM(o.total_ttc)           AS revenue_ttc,
    COUNT(DISTINCT c.customer_id) AS unique_customers
FROM orders o
JOIN customers c ON o.customer_id = c.customer_id
WHERE o.status != 'annulée'
GROUP BY c.region
ORDER BY revenue_ttc DESC;

-- Pipeline execution log
CREATE TABLE IF NOT EXISTS pipeline_log (
    id           SERIAL PRIMARY KEY,
    run_date     TIMESTAMP DEFAULT NOW(),
    customers_loaded  INTEGER,
    orders_loaded     INTEGER,
    lines_loaded      INTEGER,
    status       VARCHAR(20) DEFAULT 'success'
);

GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO electronics;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO electronics;
