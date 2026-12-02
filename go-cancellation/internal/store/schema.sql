-- Demo data for the context cancellation demo. Postgres applies this on the container's first start.

CREATE TABLE customers (
    id   BIGINT PRIMARY KEY,
    name TEXT NOT NULL
);

INSERT INTO customers (id, name) VALUES
    (1, 'Ada Lovelace'),
    (2, 'Grace Hopper'),
    (3, 'Barbara Liskov');
