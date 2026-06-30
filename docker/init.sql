-- Eidolon local test schema
-- This runs automatically when the container first starts.

CREATE TABLE IF NOT EXISTS orders (
    order_id    SERIAL PRIMARY KEY,
    customer_id INT            NOT NULL,
    product     VARCHAR(100)   NOT NULL,
    amount      NUMERIC(10, 2) NOT NULL,
    status      VARCHAR(20)    NOT NULL DEFAULT 'pending',
    created_at  TIMESTAMPTZ    NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id SERIAL PRIMARY KEY,
    name        VARCHAR(100) NOT NULL,
    email       VARCHAR(200) NOT NULL,
    tier        VARCHAR(20)  NOT NULL DEFAULT 'standard'
);

-- Seed some customers
INSERT INTO customers (name, email, tier) VALUES
    ('Alice Johnson',  'alice@example.com',  'premium'),
    ('Bob Smith',      'bob@example.com',    'standard'),
    ('Carol White',    'carol@example.com',  'premium'),
    ('Dave Brown',     'dave@example.com',   'standard');

-- Seed some orders
INSERT INTO orders (customer_id, product, amount, status) VALUES
    (1, 'Laptop',      1200.00, 'completed'),
    (1, 'Mouse',         35.00, 'completed'),
    (2, 'Keyboard',      89.00, 'pending'),
    (3, 'Monitor',      450.00, 'completed'),
    (3, 'Webcam',        75.00, 'pending'),
    (4, 'Headphones',   120.00, 'completed');
