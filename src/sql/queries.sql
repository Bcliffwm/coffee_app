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
    (payload->>'membership_discount_rate')::NUMERIC(5, 4) AS membership_discou
nt_rate,                                                                      
    (payload->>'subscription_tier') AS subscription_tier,
    (payload->>'credit_card_num')::BIGINT AS credit_card_num,
    (payload->>'order_time_created')::TIMESTAMP AS order_time_created,
    (payload->>'event_time_change') AS event_time_change
FROM order_events                                       
WHERE payload IS NOT NULL; 

SELECT o.user_id, o.asin, o.quantity, o.total_price, u.user_id, u.name, u.email, u.credit_card_num FROM orders AS o
INNER JOIN users AS u ON o.user_id = u.user_id;

SELECT o.order_id, 
o.asin, 
o.user_id, 
o.status, 
o.event_type, 
o.quantity, 
o.current_price, 
o.total_price, 
o.discounted_price, 
u.name, 
u.email, 
u.subscription_tier, 
p.title, 
p.rating 
FROM orders as o 
INNER JOIN users AS u ON o.user_id = u.user_id 
INNER JOIN products AS p ON o.asin = p.asin WHERE o.event_type = 'STATUS CHANGE' LIMIT 100