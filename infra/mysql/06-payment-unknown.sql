USE shop;

CREATE TABLE IF NOT EXISTS lab_payment_intent (
    payment_key CHAR(36) PRIMARY KEY,
    state ENUM('PENDING', 'CONFIRMED') NOT NULL
);

CREATE TABLE IF NOT EXISTS lab_provider_debit (
    payment_key CHAR(36) PRIMARY KEY,
    amount DECIMAL(12,2) NOT NULL
);
