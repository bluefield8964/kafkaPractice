USE shop;

CREATE TABLE IF NOT EXISTS lab_backfill_projection (
    source_topic VARCHAR(249) NOT NULL,
    source_partition INT NOT NULL,
    source_offset BIGINT NOT NULL,
    payload VARCHAR(255) NOT NULL,
    PRIMARY KEY (source_topic, source_partition, source_offset)
);
