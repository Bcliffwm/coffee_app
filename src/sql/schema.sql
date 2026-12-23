DROP TABLE IF EXISTS amazon_search_results;
DROP TABLE IF EXISTS google_search_results;
DROP TABLE IF EXISTS google_products;
DROP TABLE IF EXISTS amazon_products;
DROP TABLE IF EXISTS orders;
DROP TABLE IF EXISTS search_results;
DROP TABLE IF EXISTS search_metadata;
DROP TABLE IF EXISTS processed_ingestions;
DROP TABLE IF EXISTS raw_search_pages;
DROP TABLE IF EXISTS users;

DROP INDEX IF EXISTS idx_order_events_order_time;
DROP TABLE IF EXISTS order_events;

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
    ingestion_id UUID NOT NULL
        REFERENCES processed_ingestions (ingestion_id),
    status VARCHAR(32),
    created_at TIMESTAMPTZ,
    processed_at TIMESTAMPTZ,
    total_time_taken NUMERIC(8, 3),
    search_param_engine VARCHAR(32),
    total_results INT,
    query_displayed VARCHAR(255),
    page INT
);

-- 3. Master Product Catalog (1 row per unique ASIN, ready to join with Orders/Customers)
CREATE TABLE IF NOT EXISTS amazon_products (
    asin VARCHAR(32) PRIMARY KEY,
    title TEXT NOT NULL,
    rating NUMERIC(3, 2),
    current_price NUMERIC(10, 2),
    price_per_unit NUMERIC(10, 2)
);

CREATE TABLE IF NOT EXISTS google_products (
    product_id TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    rating NUMERIC(3, 2),
    reviews INTEGER
);
-- 4. Bridge Table: Where & how each product appeared in a search
CREATE TABLE IF NOT EXISTS amazon_search_results (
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
        REFERENCES amazon_products (asin)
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

CREATE TABLE IF NOT EXISTS google_search_results (result_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    search_id VARCHAR(64) NOT NULL,
    product_id TEXT NOT NULL,
    position INTEGER,
    source TEXT,
    displayed_price TEXT,
    listed_price NUMERIC(10, 2),

    CONSTRAINT fk_google_result_search
        FOREIGN KEY (search_id)
        REFERENCES search_metadata (search_id)
        ON DELETE CASCADE,

    CONSTRAINT fk_google_result_product
        FOREIGN KEY (product_id)
        REFERENCES google_products (product_id)
        ON DELETE CASCADE
);

CREATE TABLE orders (
    order_id TEXT PRIMARY KEY,

    -- Identifies the catalog product being ordered.
    asin VARCHAR(32)
        REFERENCES amazon_products (asin),

    google_product_id TEXT
        REFERENCES google_products (product_id),

    user_id INTEGER
        REFERENCES users (user_id),

    status TEXT,
    event_id TEXT,
    event_type TEXT,
    quantity INTEGER,
    current_price NUMERIC(10, 2),
    total_price NUMERIC(10, 2),
    discounted_price NUMERIC(10, 2),
    membership_discount_rate NUMERIC(5, 4),
    subscription_tier VARCHAR(16),
    order_time_created TIMESTAMP,
    event_time_change TIMESTAMP,

    -- An order must point to exactly one product catalog.
    CONSTRAINT chk_orders_one_product
        CHECK (
            (asin IS NOT NULL AND google_product_id IS NULL)
            OR
            (asin IS NULL AND google_product_id IS NOT NULL)
        )
);