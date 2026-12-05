-- 1. Staging / Raw Dump Table (matches merged_df)
CREATE TABLE IF NOT EXISTS raw_data (
    search_id VARCHAR(64),
    status VARCHAR(32),
    created_at TIMESTAMP,
    processed_at TIMESTAMP,
    total_time_taken NUMERIC(8, 3),
    search_param_engine VARCHAR(32),
    total_results INT,
    query_displayed VARCHAR(255),
    page INT,
    asin VARCHAR(32),
    position INT,
    sponsored BOOLEAN,
    title TEXT,
    price VARCHAR(32),
    rating NUMERIC(3, 2),
    extracted_price NUMERIC(10, 2),
    extracted_price_unit NUMERIC(10, 2)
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

