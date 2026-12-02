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

-- Saved reports. A report is a header plus one line per order, payment and recommendation, written in one
-- transaction, so a run that is cancelled while saving leaves neither.
CREATE TABLE reports (
    id          BIGSERIAL PRIMARY KEY,
    run_id      TEXT NOT NULL UNIQUE,
    customer_id BIGINT NOT NULL REFERENCES customers (id),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE report_lines (
    report_id BIGINT NOT NULL REFERENCES reports (id) ON DELETE CASCADE,
    section   TEXT NOT NULL CHECK (section IN ('order', 'payment', 'recommendation')),
    item_id   BIGINT NOT NULL,
    PRIMARY KEY (report_id, section, item_id)
);

-- One row per run, however it ended. Written detached from the run's cancellation.
CREATE TABLE audit_log (
    id          BIGSERIAL PRIMARY KEY,
    run_id      TEXT NOT NULL,
    customer_id BIGINT NOT NULL,
    outcome     TEXT NOT NULL CHECK (outcome IN ('ok', 'failed', 'cancelled')),
    detail      TEXT NOT NULL,
    written_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Notifications sent to customers once their report is saved. Sent in the background, after the response.
CREATE TABLE notifications (
    id          BIGSERIAL PRIMARY KEY,
    run_id      TEXT NOT NULL,
    customer_id BIGINT NOT NULL REFERENCES customers (id),
    sent_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
