USE shop;

CREATE TABLE IF NOT EXISTS lab_backpressure_result (
    run_id CHAR(36) NOT NULL,
    event_offset BIGINT NOT NULL,
    PRIMARY KEY (run_id, event_offset)
);
