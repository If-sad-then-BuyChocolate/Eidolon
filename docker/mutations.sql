-- Run these one at a time in a second terminal while Eidolon.TestApp is running.
-- Watch the console output update in real-time after each statement.
--
-- Connect:  docker exec -it eidolon-postgres psql -U eidolon -d eidolon_test

-- 1. Complete a pending order — should move it out of [pending_orders]
--    and add to [customer_spend] for customer 2
UPDATE orders SET status = 'completed' WHERE order_id = 3;

-- 2. Add a brand-new order — should appear immediately in [pending_orders]
INSERT INTO orders (customer_id, product, amount, status)
VALUES (1, 'USB Hub', 29.99, 'pending');

-- 3. Complete the order above — disappears from pending, adds to customer 1 spend
UPDATE orders SET status = 'completed' WHERE product = 'USB Hub';

-- 4. Upgrade Dave to premium — he should appear in [premium_customers]
UPDATE customers SET tier = 'premium' WHERE customer_id = 4;

-- 5. Add a large order for Carol
INSERT INTO orders (customer_id, product, amount, status)
VALUES (3, 'Standing Desk', 899.00, 'completed');

-- 6. Cancel (delete) an existing order — watch [customer_spend] update
DELETE FROM orders WHERE order_id = 2;  -- Mouse, customer 1

-- 7. Downgrade Alice from premium — she should vanish from [premium_customers]
UPDATE customers SET tier = 'standard' WHERE customer_id = 1;
