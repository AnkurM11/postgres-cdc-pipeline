-- =====================================================================
-- 01_schema.sql
-- Runs automatically on the first start of the PostgreSQL container.
-- Creates the source table and prepares it for logical replication (CDC).
-- =====================================================================

-- Source table, as defined in the assignment.

CREATE TABLE customers (
customer_id SERIAL PRIMARY KEY,
full_name VARCHAR(100) NOT NULL,
email VARCHAR(100) UNIQUE NOT NULL,
status VARCHAR(20) DEFAULT 'ACTIVE',
updated_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);
--For sending not just the id instead the complete last row
ALTER TABLE customers REPLICA IDENTITY FULL;

--From postgress this table changes will be tracked 
CREATE PUBLICATION dbz_publication FOR TABLE public.customers;

-- Baseline rows, captured by Debezium's initial snapshot (op = 'r').
INSERT INTO customers (full_name, email) VALUES
    ('Aarav Mehta',  'aarav.mehta@example.com'),
    ('Isha Kapoor',  'isha.kapoor@example.com'),
    ('Rohan Das',    'rohan.das@example.com');