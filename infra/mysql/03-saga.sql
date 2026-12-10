USE shop;

CREATE TABLE IF NOT EXISTS saga_actions (
    order_id CHAR(36) NOT NULL,
    action VARCHAR(16) NOT NULL,
    source_event CHAR(36) NOT NULL,
    outcome VARCHAR(16) NOT NULL,
    PRIMARY KEY (order_id, action)
);

CREATE TABLE IF NOT EXISTS order_saga (
    order_id CHAR(36) PRIMARY KEY,
    payment VARCHAR(16),
    inventory VARCHAR(16),
    state VARCHAR(16) NOT NULL DEFAULT 'PENDING'
);
