-- ============================================================
-- seed_new_orders.sql — add NEW rows to raw.* to test a DAG run

-- ============================================================
ALTER TABLE raw.order_items DROP CONSTRAINT order_items_pkey; --remove

ALTER TABLE staging.order_items
ADD CONSTRAINT order_items_pkey PRIMARY KEY (order_id, order_item_id); --add
-- ---------- 1) two new orders (dates AFTER the Olist range) ----------
INSERT INTO raw.orders
    (order_id, customer_id, order_status, order_purchase_timestamp,
     order_delivered_customer_date, order_estimated_delivery_date)
SELECT v.order_id, v.customer_id, v.order_status,
       v.order_purchase_timestamp::timestamp,
       v.order_delivered_customer_date::timestamp,
       v.order_estimated_delivery_date::timestamp
FROM (VALUES
    ('new_order_0001',
     (SELECT customer_id FROM raw.customers ORDER BY customer_id LIMIT 1),
     'delivered', '2019-01-15 10:30:00', '2019-01-18 14:00:00', '2019-01-25 00:00:00'),
    ('new_order_0002',
     (SELECT customer_id FROM raw.customers ORDER BY customer_id DESC  LIMIT 1),
     'shipped',   '2019-01-16 09:00:00', NULL,                 '2019-01-28 00:00:00')
) AS v(order_id, customer_id, order_status, order_purchase_timestamp,
       order_delivered_customer_date, order_estimated_delivery_date)
WHERE NOT EXISTS (SELECT 1 FROM raw.orders WHERE order_id = v.order_id);

-- ---------- 2) items for those orders ----------
INSERT INTO raw.order_items
    (order_id, order_item_id, product_id, seller_id, price, freight_value)
SELECT v.order_id, v.order_item_id::int, v.product_id, v.seller_id,
       v.price::numeric, v.freight_value::numeric
FROM (VALUES
    ('new_order_0001', 1,
     (SELECT product_id FROM raw.products ORDER BY product_id LIMIT 1),
     (SELECT seller_id  FROM raw.sellers  ORDER BY seller_id  LIMIT 1),
     199.90, 18.50),
    ('new_order_0001', 2,
     (SELECT product_id FROM raw.products ORDER BY product_id DESC LIMIT 1),
     (SELECT seller_id  FROM raw.sellers  ORDER BY seller_id DESC LIMIT 1),
     49.50, 9.90),
    ('new_order_0002', 1,
     (SELECT product_id FROM raw.products ORDER BY product_id LIMIT 1 OFFSET 10),
     (SELECT seller_id  FROM raw.sellers  ORDER BY seller_id  LIMIT 1 OFFSET 5),
     599.00, 0.00)
) AS v(order_id, order_item_id, product_id, seller_id, price, freight_value)
WHERE NOT EXISTS (
    SELECT 1 FROM raw.order_items i
    WHERE i.order_id = v.order_id AND i.order_item_id = v.order_item_id);

-- ---------- 3) payments for those orders ----------
INSERT INTO raw.order_payments
    (order_id, payment_sequential, payment_type,
     payment_installments, payment_value)
SELECT v.order_id, v.payment_sequential::int, v.payment_type,
       v.payment_installments::int, v.payment_value::numeric
FROM (VALUES
    ('new_order_0001', 1, 'credit_card', 3, 249.40),
    ('new_order_0001', 2, 'voucher',     1, 0.00),
    ('new_order_0002', 1, 'boleto',      1, 599.00)
) AS v(order_id, payment_sequential, payment_type,
       payment_installments, payment_value)
WHERE NOT EXISTS (
    SELECT 1 FROM raw.order_payments p
    WHERE p.order_id = v.order_id AND p.payment_sequential = v.payment_sequential);

-- ---------- 4) reviews for those orders ----------
INSERT INTO raw.order_reviews
    (review_id, order_id, review_score, review_comment_title,
     review_comment_message, review_creation_date, review_answer_timestamp)
SELECT v.review_id, v.order_id, v.review_score::int, v.review_comment_title,
       v.review_comment_message,
       v.review_creation_date::timestamp,
       v.review_answer_timestamp::timestamp
FROM (VALUES
    ('new_review_0001', 'new_order_0001', 5, 'Otimo',
     'Chegou antes do prazo', '2019-01-19 12:00:00', '2019-01-19 18:30:00'),
    ('new_review_0002', 'new_order_0002', 4, NULL,
     NULL, '2019-01-20 08:00:00', NULL)
) AS v(review_id, order_id, review_score, review_comment_title,
       review_comment_message, review_creation_date, review_answer_timestamp)
WHERE NOT EXISTS (
    SELECT 1 FROM raw.order_reviews r WHERE r.review_id = v.review_id);

-- ---------- 5) verify what you just added ----------
SELECT 'orders' AS t, count(*) FROM raw.orders WHERE order_id LIKE 'new_order%'
UNION ALL SELECT 'order_items', count(*) FROM raw.order_items WHERE order_id LIKE 'new_order%'
UNION ALL SELECT 'order_payments', count(*) FROM raw.order_payments WHERE order_id LIKE 'new_order%'
UNION ALL SELECT 'order_reviews', count(*) FROM raw.order_reviews WHERE review_id LIKE 'new_review%';

