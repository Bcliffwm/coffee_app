BEGIN;

-- Keep events from being inserted while the trigger and backfill
-- are installed. They can resume after this transaction commits.
LOCK TABLE order_events IN SHARE ROW EXCLUSIVE MODE;

-- Overall status and the event ordering information used by the
-- current-order projection.
ALTER TABLE orders
    ADD COLUMN IF NOT EXISTS status TEXT,
    ADD COLUMN IF NOT EXISTS last_event_at TIMESTAMPTZ,
    ADD COLUMN IF NOT EXISTS last_event_id TEXT;

-- Reject unexpected overall statuses for new or updated rows.
-- Existing rows are not checked until the constraint is validated.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1
        FROM pg_constraint
        WHERE conrelid = 'public.orders'::regclass
          AND conname = 'orders_status_check'
    ) THEN
        ALTER TABLE orders
            ADD CONSTRAINT orders_status_check
            CHECK (status IN ('PROCESSING', 'COMPLETED', 'CANCELLED'))
            NOT VALID;
    END IF;
END;
$$;


-- Apply one stored event to the current-order table.
CREATE OR REPLACE FUNCTION apply_order_event(p_event_id TEXT)
RETURNS VOID
LANGUAGE plpgsql
AS $$
DECLARE
    v_event order_events%ROWTYPE;
    v_data JSONB;
    v_event_status TEXT;
    v_order_status TEXT;
    v_effective_time TIMESTAMPTZ;
BEGIN
    SELECT *
    INTO STRICT v_event
    FROM order_events
    WHERE event_id = p_event_id;

    -- Support both nested order_details and flat event payloads.
    -- Fields at the top level take precedence.
    v_data :=
        COALESCE(v_event.payload -> 'order_details', '{}'::jsonb)
        || v_event.payload;

    v_event_status := UPPER(
        COALESCE(v_event.status, v_data ->> 'status', '')
    );

    v_order_status := CASE v_event_status
        WHEN 'ORDER PENDING' THEN 'PROCESSING'
        WHEN 'ORDERED'       THEN 'PROCESSING'
        WHEN 'SHIPPED'       THEN 'PROCESSING'
        WHEN 'DELAYED'       THEN 'PROCESSING'
        WHEN 'DELIVERED'     THEN 'COMPLETED'
        WHEN 'CANCELLED'     THEN 'CANCELLED'
        ELSE NULL
    END;

    IF v_order_status IS NULL THEN
        RAISE EXCEPTION
            'Unsupported status "%" for event %',
            v_event_status,
            v_event.event_id;
    END IF;

    -- Assumption: existing timestamp-without-time-zone event_time
    -- values represent UTC.
    v_effective_time := COALESCE(
        v_event.event_time AT TIME ZONE 'UTC',
        v_event.received_at
    );

    INSERT INTO orders (
        order_id,
        asin,
        google_product_id,
        user_id,
        quantity,
        current_price,
        total_price,
        discounted_price,
        order_time_created,
        event_time_change,
        status,
        last_event_at,
        last_event_id
    )
    VALUES (
        v_event.order_id,
        NULLIF(v_data ->> 'asin', ''),
        NULLIF(v_data ->> 'google_product_id', ''),
        NULLIF(v_data ->> 'user_id', '')::INTEGER,
        NULLIF(v_data ->> 'quantity', '')::INTEGER,
        NULLIF(v_data ->> 'current_price', '')::NUMERIC(10, 2),
        NULLIF(v_data ->> 'total_price', '')::NUMERIC(10, 2),
        NULLIF(v_data ->> 'discounted_price', '')::NUMERIC(10, 2),
        NULLIF(v_data ->> 'order_time_created', '')::TIMESTAMP,
        v_event.event_time,
        v_order_status,
        v_effective_time,
        v_event.event_id
    )
    ON CONFLICT (order_id) DO UPDATE
    SET
        status = EXCLUDED.status,
        event_time_change = EXCLUDED.event_time_change,
        last_event_at = EXCLUDED.last_event_at,
        last_event_id = EXCLUDED.last_event_id
    WHERE
        orders.last_event_at IS NULL
        OR (orders.last_event_at, COALESCE(orders.last_event_id, ''))
           < (EXCLUDED.last_event_at, EXCLUDED.last_event_id);
END;
$$;


-- Trigger wrapper for newly inserted events.
CREATE OR REPLACE FUNCTION project_new_order_event()
RETURNS TRIGGER
LANGUAGE plpgsql
AS $$
BEGIN
    PERFORM apply_order_event(NEW.event_id);
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS order_events_insert_orders ON order_events;

CREATE TRIGGER order_events_insert_orders
AFTER INSERT ON order_events
FOR EACH ROW
EXECUTE FUNCTION project_new_order_event();


-- Apply historical events in a deterministic order. The function's
-- comparison also prevents an older event from replacing a newer one.
DO $$
DECLARE
    event_row RECORD;
BEGIN
    FOR event_row IN
        SELECT event_id
        FROM order_events
        ORDER BY
            COALESCE(event_time AT TIME ZONE 'UTC', received_at),
            event_id
    LOOP
        PERFORM apply_order_event(event_row.event_id);
    END LOOP;
END;
$$;

COMMIT;