DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS order_events;
DROP TABLE IF EXISTS search_results;
DROP TABLE IF EXISTS processed_ingestions;
DROP TABLE IF EXISTS products;
DROP TABLE IF EXISTS raw_search_pages;
DROP TABLE IF EXISTS search_metadata;
DROP TABLE IF EXISTS users;

-- 1. Staging / Raw Dump Table (matches merged_df)
CREATE TABLE IF NOT EXISTS raw_search_pages (
    raw_page_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    ingestion_id UUID NOT NULL,
    page_index INTEGER NOT NULL,
    ingested_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    payload JSONB NOT NULL,
    UNIQUE (ingestion_id, page_index)
);

CREATE TABLE IF NOT EXISTS processed_ingestions (
    ingestion_id UUID PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
);

-- 2. Parent Table: Search API Calls
CREATE TABLE IF NOT EXISTS search_metadata (
    search_id VARCHAR(64) PRIMARY KEY,
    status VARCHAR(32),
    created_at TIMESTAMP,
    processed_at TIMESTAMP,
    total_time_taken NUMERIC(8, 3),
    search_param_engine VARCHAR(32),
    total_results INT,
    query_displayed VARCHAR(255),
    page INT
);

-- 3. Master Product Catalog (1 row per unique ASIN, ready to join with Orders/Customers)
CREATE TABLE IF NOT EXISTS products (
    asin VARCHAR(32) PRIMARY KEY,
    title TEXT NOT NULL,
    rating NUMERIC(3, 2),
    current_price NUMERIC(10, 2),
    price_per_unit NUMERIC(10, 2)
);

-- 4. Bridge Table: Where & how each product appeared in a search
CREATE TABLE IF NOT EXISTS search_results (
    result_id SERIAL PRIMARY KEY,
    search_id VARCHAR(64) NOT NULL,
    asin VARCHAR(32) NOT NULL,
    position INT NOT NULL,
    sponsored BOOLEAN DEFAULT FALSE,
    listed_price NUMERIC(10, 2),
    CONSTRAINT fk_search_metadata
        FOREIGN KEY (search_id)
        REFERENCES search_metadata (search_id)
        ON DELETE CASCADE,
    CONSTRAINT fk_product_asin
        FOREIGN KEY (asin)
        REFERENCES products (asin)
        ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS users (
    user_id INTEGER PRIMARY KEY,
    name VARCHAR(128),
    username VARCHAR(128),
    ssn VARCHAR(16),
    job_title VARCHAR(64),
    email VARCHAR(128),
    street_address VARCHAR(256),
    city VARCHAR(256),
    state_abbr VARCHAR(2),
    zip_code VARCHAR(8),
    card_name VARCHAR(32),
    cardholder_name VARCHAR(64),
    credit_card_num BIGINT,
    expiration_date DATE,
    security_number INTEGER,
    subscription_tier VARCHAR(16),
    membership_discount_rate FLOAT
);

CREATE TABLE IF NOT EXISTS order_events (
    event_id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    status TEXT,
    -- Producer currently emits local timestamps without a timezone.
    event_time TIMESTAMP,
    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    topic TEXT NOT NULL,
    kafka_partition INTEGER NOT NULL,
    kafka_offset BIGINT NOT NULL,
    payload JSONB NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_order_events_order_time
    ON order_events (order_id, event_time);

CREATE TABLE IF NOT EXISTS orders AS
SELECT
    (payload->>'event_id') AS event_id,
    (payload->>'order_id') AS order_id,
    (payload->>'user_id')::INT AS user_id,
    (payload->>'asin') AS asin,
    (payload->>'status') AS status,
    (payload->>'event_type') AS event_type,
    (payload->>'quantity')::INT AS quantity,
    (payload->>'current_price')::NUMERIC(10, 2) AS current_price,
    (payload->>'total_price')::NUMERIC(10, 2) AS total_price,
    (payload->>'discounted_price')::NUMERIC(10, 2) AS discounted_price,
    (payload->>'membership_discount_rate')::NUMERIC(5, 4) AS membership_discount_rate,
    (payload->>'subscription_tier') AS subscription_tier,
    (payload->>'credit_card_num')::BIGINT AS credit_card_num,
    (payload->>'order_time_created')::TIMESTAMP AS order_time_created,
    (payload->>'event_time_change') AS event_time_change
FROM order_events
WHERE payload IS NOT NULL;
