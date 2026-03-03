-- CDC target tables
CREATE TABLE IF NOT EXISTS staging.orders (
    order_id    VARCHAR(64) NOT NULL,
    user_id     VARCHAR(32),
    amount      NUMBER(18,4),
    status      VARCHAR(32),
    created_at  TIMESTAMP_NTZ,
    _op         VARCHAR(16),
    _cdc_ts     BIGINT,
    _loaded_at  TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP()
) CLUSTER BY (DATE(created_at));
