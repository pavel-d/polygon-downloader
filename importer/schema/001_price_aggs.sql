CREATE TABLE IF NOT EXISTS price_aggs (
    window_start_ns BIGINT NOT NULL,
    bar_interval VARCHAR(10) NOT NULL,
    ticker VARCHAR(16) NOT NULL,
    volume BIGINT NOT NULL,
    open DECIMAL(16,6) NOT NULL,
    close DECIMAL(16,6) NOT NULL,
    high DECIMAL(16,6) NOT NULL,
    low DECIMAL(16,6) NOT NULL,
    transactions BIGINT NULL,
    PRIMARY KEY (bar_interval, ticker, window_start_ns),
    KEY idx_ticker_time (ticker, window_start_ns)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

