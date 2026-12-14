BEGIN;

-- Prevent inserts during setup so no event falls between
-- the backfill and creation of the trigger.
LOCK TABLE order_events IN SHARE ROW EXCLUSIVE MODE;


-- Extract the fields needed for the orders table.
-- Supports both flat payloads and payloads with order_details.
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
    data->>'asin' AS asin,
    data->>'status' AS status,
    data->>'event_type' AS event_type,
    NULLIF(data->>'quantity', '')::INT AS quantity,
    NULLIF(data->>'current_price', '')::NUMERIC(10, 2) AS current_price,
    NULLIF(data->>'total_price', '')::NUMERIC(10, 2) AS total_price,
    NULLIF(data->>'discounted_price', '')::NUMERIC(10, 2) AS discounted_price,
    NULLIF(data->>'membership_discount_rate', '')::NUMERIC(5, 4)
        AS membership_discount_rate,
    data->>'subscription_tier' AS subscription_tier,
    NULLIF(data->>'credit_card_num', '')::BIGINT AS credit_card_num,
    NULLIF(data->>'order_time_created', '')::TIMESTAMP AS order_time_created,
    data->>'event_time_change' AS event_time_change
FROM event_data;


-- Create the table if it doesn't already exist.
CREATE TABLE IF NOT EXISTS orders AS
SELECT *
FROM order_events_projection
WITH NO DATA;


-- Each event can be inserted into orders only once.
CREATE UNIQUE INDEX IF NOT EXISTS orders_event_id_unique
ON orders (event_id);


-- This function is called by the trigger after an event is inserted.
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
        event_time_change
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
        event_time_change
    FROM order_events_projection
    WHERE event_id = NEW.event_id
    ON CONFLICT (event_id) DO NOTHING;

    RETURN NEW;
END;
$$;


-- Install the trigger for future events.
DROP TRIGGER IF EXISTS order_events_insert_orders ON order_events;

CREATE TRIGGER order_events_insert_orders
AFTER INSERT ON order_events
FOR EACH ROW
EXECUTE FUNCTION insert_order_from_event();


-- Backfill the events that are already in order_events.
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
    event_time_change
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
    event_time_change
FROM order_events_projection
ON CONFLICT (event_id) DO NOTHING;

COMMIT;