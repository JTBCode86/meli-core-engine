CREATE TABLE checkout_orders (
    id UUID PRIMARY KEY,
    owner VARCHAR(100) NOT NULL,
    idempotency_key VARCHAR(128) NOT NULL,
    product_id VARCHAR(100) NOT NULL,
    quantity INTEGER NOT NULL,
    amount NUMERIC(12, 2) NOT NULL,
    status VARCHAR(32) NOT NULL,
    result TEXT,
    created_at TIMESTAMP NOT NULL,
    CONSTRAINT checkout_owner_key_unique UNIQUE (owner, idempotency_key)
);

CREATE INDEX checkout_orders_status_idx ON checkout_orders (status);
