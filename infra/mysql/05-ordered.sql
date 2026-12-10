USE shop;

CREATE TABLE IF NOT EXISTS lab_ordered_state (
    aggregate_id CHAR(36) PRIMARY KEY,
    applied_version BIGINT NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS lab_ordered_event (
    aggregate_id CHAR(36) NOT NULL,
    event_version BIGINT NOT NULL,
    applied BOOLEAN NOT NULL DEFAULT FALSE,
    PRIMARY KEY (aggregate_id, event_version)
);
