ALTER TABLE checkout_orders ADD COLUMN traceparent VARCHAR(55);
ALTER TABLE checkout_orders ADD COLUMN tracestate VARCHAR(512);
ALTER TABLE outbox_events ADD COLUMN traceparent VARCHAR(55);
ALTER TABLE outbox_events ADD COLUMN tracestate VARCHAR(512);
