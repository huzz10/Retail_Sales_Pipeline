-- Task 5: Star Schema for Retail Sales DW
-- Fact Sales + Dim Customer + Dim Product + Dim Date

CREATE SCHEMA IF NOT EXISTS retail;

CREATE TABLE IF NOT EXISTS retail.dim_customer (
    customer_id   VARCHAR(20) PRIMARY KEY,
    gender        VARCHAR(10) NOT NULL,
    age           INTEGER NOT NULL CHECK (age BETWEEN 1 AND 120)
);

CREATE TABLE IF NOT EXISTS retail.dim_product (
    product_key       SERIAL PRIMARY KEY,
    product_category  VARCHAR(50) NOT NULL UNIQUE
);

CREATE TABLE IF NOT EXISTS retail.dim_date (
    date_key      INTEGER PRIMARY KEY,
    sale_date     DATE NOT NULL UNIQUE,
    year          INTEGER NOT NULL,
    quarter       INTEGER NOT NULL CHECK (quarter BETWEEN 1 AND 4),
    month         INTEGER NOT NULL CHECK (month BETWEEN 1 AND 12),
    day           INTEGER NOT NULL CHECK (day BETWEEN 1 AND 31),
    day_of_week   VARCHAR(15) NOT NULL,
    week_of_year  INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS retail.fact_sales (
    transaction_id  INTEGER PRIMARY KEY,
    customer_id     VARCHAR(20) NOT NULL REFERENCES retail.dim_customer (customer_id),
    product_key     INTEGER NOT NULL REFERENCES retail.dim_product (product_key),
    date_key        INTEGER NOT NULL REFERENCES retail.dim_date (date_key),
    quantity        INTEGER NOT NULL CHECK (quantity > 0),
    price_per_unit  NUMERIC(12, 2) NOT NULL CHECK (price_per_unit > 0),
    total_amount    NUMERIC(14, 2) NOT NULL CHECK (total_amount > 0)
);

CREATE INDEX IF NOT EXISTS idx_fact_sales_customer ON retail.fact_sales (customer_id);
CREATE INDEX IF NOT EXISTS idx_fact_sales_product ON retail.fact_sales (product_key);
CREATE INDEX IF NOT EXISTS idx_fact_sales_date ON retail.fact_sales (date_key);

-- Watermark table for incremental loading (Task 6)
CREATE TABLE IF NOT EXISTS retail.etl_watermark (
    pipeline_name     VARCHAR(100) PRIMARY KEY,
    last_transaction_id INTEGER NOT NULL DEFAULT 0,
    last_sale_date    DATE,
    updated_at        TIMESTAMP NOT NULL DEFAULT NOW()
);

INSERT INTO retail.etl_watermark (pipeline_name, last_transaction_id)
VALUES ('retail_sales_etl', 0)
ON CONFLICT (pipeline_name) DO NOTHING;
