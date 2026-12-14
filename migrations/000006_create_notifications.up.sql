CREATE TABLE notifications (
    id       UUID PRIMARY KEY,
    order_id UUID NOT NULL REFERENCES orders(id) ON DELETE RESTRICT,
    user_id  UUID NOT NULL REFERENCES users(id) ON DELETE RESTRICT,
    channel  TEXT NOT NULL,
    status   TEXT NOT NULL CHECK (status IN ('sent', 'failed')),
    message  TEXT NOT NULL,
    sent_at  TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX idx_notifications_order_id ON notifications (order_id);
CREATE INDEX idx_notifications_user_id_sent_at ON notifications (user_id, sent_at DESC, id DESC);
