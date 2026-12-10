USE shop;

CREATE TABLE IF NOT EXISTS order_projection (
    id CHAR(36) PRIMARY KEY,
    amount DECIMAL(12,2) NOT NULL,
    currency CHAR(3) NOT NULL,
    version BIGINT NOT NULL
);
