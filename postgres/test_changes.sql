-- Test changes for CDC verification.
-- Starting state: 1 Aarav (ACTIVE), 2 Isha (INACTIVE), 4 Neha (ACTIVE)

-- insert
INSERT INTO customers (full_name, email) VALUES ('Vikram Singh', 'vikram.singh@example.com');

-- single update
UPDATE customers SET status = 'SUSPENDED', updated_at = CURRENT_TIMESTAMP
WHERE email = 'aarav.mehta@example.com';

-- two updates on the same row: only the latest must survive
UPDATE customers SET email = 'neha.s@example.com', updated_at = CURRENT_TIMESTAMP
WHERE email = 'neha.sharma@example.com';
UPDATE customers SET status = 'INACTIVE', updated_at = CURRENT_TIMESTAMP
WHERE email = 'neha.s@example.com';

-- delete
DELETE FROM customers WHERE email = 'isha.kapoor@example.com';

-- insert followed by delete: row must not appear in Silver
INSERT INTO customers (full_name, email) VALUES ('Priya Nair', 'priya.nair@example.com');
DELETE FROM customers WHERE email = 'priya.nair@example.com';

SELECT * FROM customers ORDER BY customer_id;