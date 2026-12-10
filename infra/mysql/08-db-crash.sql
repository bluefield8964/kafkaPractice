USE shop;
CREATE TABLE IF NOT EXISTS lab_crash_balance (
    run_id CHAR(36) PRIMARY KEY,
    balance INT NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS lab_crash_inbox (
    run_id CHAR(36) PRIMARY KEY
);
