USE shop;

CREATE TABLE IF NOT EXISTS lab_reliability_processed (
    event_id CHAR(36) PRIMARY KEY,
    processed_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)
);
