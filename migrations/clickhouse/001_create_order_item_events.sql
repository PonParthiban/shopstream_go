CREATE DATABASE IF NOT EXISTS shopstream_analytics;

CREATE TABLE IF NOT EXISTS shopstream_analytics.order_item_events
(
    event_id          UUID,
    event_type        LowCardinality(String),
    order_id          UUID,
    user_id           UUID,
    product_id        UUID,
    quantity          UInt32,
    unit_price_cents  Int64,
    line_total_cents  Int64,
    order_total_cents Int64,
    status            LowCardinality(String),
    previous_status   LowCardinality(String),
    created_at        DateTime64(3, 'UTC'),
    event_time        DateTime64(3, 'UTC'),
    ingested_at       DateTime64(3, 'UTC') DEFAULT now64(3)
)
ENGINE = MergeTree()
PARTITION BY toYYYYMM(created_at)
ORDER BY (created_at, order_id, event_type, product_id);
