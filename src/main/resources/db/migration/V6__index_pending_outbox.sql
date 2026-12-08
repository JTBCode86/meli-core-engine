ALTER TABLE outbox_events ADD COLUMN last_attempted_at TIMESTAMP;

CREATE INDEX outbox_pending_created_idx ON outbox_events (last_attempted_at ASC NULLS FIRST, created_at, id)
    WHERE processed = false;
