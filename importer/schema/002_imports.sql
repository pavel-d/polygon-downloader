CREATE TABLE IF NOT EXISTS imports (
    bar_interval VARCHAR(10) NOT NULL,
    trade_date DATE NOT NULL,
    imported_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (bar_interval, trade_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

