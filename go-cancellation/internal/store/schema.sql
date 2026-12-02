-- Demo data for the context cancellation demo. Postgres applies this on the container's first start; after
-- changing it, recreate the database with `make db-down db-up`.

-- Raises an error on the server, so a scenario can make a query fail with a real Postgres error.
CREATE FUNCTION canceldemo_fail(message TEXT) RETURNS VOID LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION '%', message;
END
$$;

CREATE TABLE customers (
    id   BIGINT PRIMARY KEY,
    name TEXT NOT NULL
);

CREATE TABLE orders (
    id          BIGINT PRIMARY KEY,
    customer_id BIGINT NOT NULL REFERENCES customers (id),
    total_cents BIGINT NOT NULL
);

CREATE TABLE payments (
    id           BIGINT PRIMARY KEY,
    customer_id  BIGINT NOT NULL REFERENCES customers (id),
    amount_cents BIGINT NOT NULL,
    method       TEXT NOT NULL
);

CREATE TABLE products (
    id   BIGINT PRIMARY KEY,
    name TEXT NOT NULL
);

CREATE TABLE recommendations (
    customer_id BIGINT NOT NULL REFERENCES customers (id),
    product_id  BIGINT NOT NULL REFERENCES products (id),
    PRIMARY KEY (customer_id, product_id)
);

INSERT INTO customers (id, name) VALUES
    (1, 'Ada Lovelace'),
    (2, 'Grace Hopper'),
    (3, 'Barbara Liskov');

INSERT INTO orders (id, customer_id, total_cents) VALUES
    (101, 1, 4200),
    (102, 1, 1999),
    (103, 2, 12500),
    (104, 3, 800);

INSERT INTO payments (id, customer_id, amount_cents, method) VALUES
    (201, 1, 4200, 'card'),
    (202, 1, 1999, 'bank-transfer'),
    (203, 2, 12500, 'card'),
    (204, 3, 800, 'card');

INSERT INTO products (id, name) VALUES
    (301, 'Analytical Engine manual'),
    (302, 'Punched cards (box of 500)'),
    (303, 'COBOL pocket reference'),
    (304, 'Abstract data types primer');

INSERT INTO recommendations (customer_id, product_id) VALUES
    (1, 301),
    (1, 302),
    (2, 303),
    (3, 304);
