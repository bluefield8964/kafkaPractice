USE shop;

ALTER TABLE lab_payment_intent
    MODIFY state ENUM('PENDING', 'CONFIRMED', 'REJECTED') NOT NULL;

CREATE TABLE IF NOT EXISTS lab_provider_rejection (
    payment_key CHAR(36) PRIMARY KEY
);
