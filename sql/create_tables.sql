-- CDC current-state target. One row per source table and id, payload
-- holds the full row as JSON so schema evolution (new columns) needs
-- no DDL change. The sink MERGEs into this table.
CREATE SCHEMA IF NOT EXISTS staging;

CREATE TABLE IF NOT EXISTS staging.cdc_events (
    source_table VARCHAR(128) NOT NULL,
    id           VARCHAR(64) NOT NULL,
    payload      VARIANT,
    cdc_ts       BIGINT,
    loaded_at    TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP(),
    PRIMARY KEY (source_table, id)
);
