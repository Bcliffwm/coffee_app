BEGIN;

-- Prevent event inserts while the view, trigger, and backfill are updated.
LOCK TABLE order_events IN SHARE ROW EXCLUSIVE MODE;


-- Extract fields from flat payloads or nested order_details.
-- Top-level fields take precedence if a field appears in both places.
CREATE OR REPLACE VIEW order_events_projection AS
WITH event_data AS (
    SELECT
        event_id,
        COALESCE(payload->'order_details', '{}'::jsonb) || payload AS data
    FROM order_events
    WHERE payload IS NOT NULL
)
SELECT
    event_id,
    data->>'order_id' AS order_id,
    NULLIF(data->>'user_id', '')::INT AS user_id,
    NULLIF(data->>'asin', '') AS asin,
    data->>'status' AS status,
    data->>'event_type' AS event_type,
    NULLIF(data->>'quantity', '')::INT AS quantity,
    NULLIF(data->>'current_price', '')::NUMERIC(10, 2) AS current_price,
    NULLIF(data->>'total_price', '')::NUMERIC(10, 2) AS total_price,
    NULLIF(data->>'discounted_price', '')::NUMERIC(10, 2)
        AS discounted_price,
    NULLIF(data->>'membership_discount_rate', '')::NUMERIC(5, 4)
        AS membership_discount_rate,
    data->>'subscription_tier' AS subscription_tier,
    NULLIF(data->>'credit_card_num', '')::BIGINT AS credit_card_num,
    NULLIF(data->>'order_time_created', '')::TIMESTAMP
        AS order_time_created,
    NULLIF(NULLIF(data->>'event_time_change', ''), '0.0.0.0.0.0')::TIMESTAMP AS event_time_change,

    -- Appended to preserve the existing view's column order.
    NULLIF(data->>'google_product_id', '') AS google_product_id
FROM event_data;


-- For a fresh database, create the table using the view's column types.
CREATE TABLE IF NOT EXISTS orders AS
SELECT *
FROM order_events_projection
WITH NO DATA;


-- For an existing orders table, add the new column if needed.
ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS google_product_id TEXT;

ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS credit_card_num BIGINT;

ALTER TABLE google_products
    ADD COLUMN IF NOT EXISTS current_price NUMERIC(10, 2);

-- Preserve the current one-row-per-event behavior.
CREATE UNIQUE INDEX IF NOT EXISTS orders_event_id_unique
    ON orders (event_id);


-- Add catalog references and enforce exactly one product ID.
-- NOT VALID leaves existing rows in place, but new or updated rows must
-- satisfy the constraints. Existing rows can be checked and validated later.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'orders'::regclass
          AND conname = 'orders_amazon_product_fk'
    ) THEN
        ALTER TABLE orders
            ADD CONSTRAINT orders_amazon_product_fk
            FOREIGN KEY (asin)
            REFERENCES amazon_products (asin)
            NOT VALID;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'orders'::regclass
          AND conname = 'orders_google_product_fk'
    ) THEN
        ALTER TABLE orders
            ADD CONSTRAINT orders_google_product_fk
            FOREIGN KEY (google_product_id)
            REFERENCES google_products (product_id)
            NOT VALID;
    END IF;

    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'orders'::regclass
          AND conname = 'orders_one_product_check'
    ) THEN
        ALTER TABLE orders
            ADD CONSTRAINT orders_one_product_check
            CHECK (
                (asin IS NOT NULL AND google_product_id IS NULL)
                OR
                (asin IS NULL AND google_product_id IS NOT NULL)
            )
            NOT VALID;
    END IF;
END;
$$;


-- Project each newly inserted event into orders.
CREATE OR REPLACE FUNCTION insert_order_from_event()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    INSERT INTO orders (
        event_id,
        order_id,
        user_id,
        asin,
        status,
        event_type,
        quantity,
        current_price,
        total_price,
        discounted_price,
        membership_discount_rate,
        subscription_tier,
        credit_card_num,
        order_time_created,
        event_time_change,
        google_product_id
    )
    SELECT
        event_id,
        order_id,
        user_id,
        asin,
        status,
        event_type,
        quantity,
        current_price,
        total_price,
        discounted_price,
        membership_discount_rate,
        subscription_tier,
        credit_card_num,
        order_time_created,
        event_time_change,
        google_product_id
    FROM order_events_projection
    WHERE event_id = NEW.event_id
    ON CONFLICT (event_id) DO NOTHING;

    RETURN NEW;
END;
$$;


DROP TRIGGER IF EXISTS order_events_insert_orders ON order_events;

CREATE TRIGGER order_events_insert_orders
AFTER INSERT ON order_events
FOR EACH ROW
EXECUTE FUNCTION insert_order_from_event();


-- Add historical events that have not already been projected.
INSERT INTO orders (
    event_id,
    order_id,
    user_id,
    asin,
    status,
    event_type,
    quantity,
    current_price,
    total_price,
    discounted_price,
    membership_discount_rate,
    subscription_tier,
    credit_card_num,
    order_time_created,
    event_time_change,
    google_product_id
)
SELECT
    event_id,
    order_id,
    user_id,
    asin,
    status,
    event_type,
    quantity,
    current_price,
    total_price,
    discounted_price,
    membership_discount_rate,
    subscription_tier,
    credit_card_num,
    order_time_created,
    event_time_change,
    google_product_id
FROM order_events_projection
ON CONFLICT (event_id) DO NOTHING;

COMMIT;