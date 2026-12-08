ALTER TABLE checkout_orders ADD COLUMN payment_status VARCHAR(16) NOT NULL DEFAULT 'PENDING';

UPDATE checkout_orders
SET payment_status = 'APPROVED'
WHERE EXISTS (
    SELECT 1 FROM outbox_events
    WHERE aggregate_id = CAST(checkout_orders.id AS VARCHAR)
      AND event_type = 'PAYMENT_APPROVED'
);

CREATE TABLE processed_payment_events (
    id UUID PRIMARY KEY,
    order_id UUID NOT NULL,
    event_type VARCHAR(32) NOT NULL,
    amount NUMERIC(12, 2) NOT NULL
);

CREATE TABLE payment_projections (
    order_id UUID PRIMARY KEY,
    amount NUMERIC(12, 2) NOT NULL,
    status VARCHAR(16) NOT NULL,
    revision BIGINT NOT NULL
);
