CREATE TABLE IF NOT EXISTS splits (
    ticker VARCHAR(32) NOT NULL,
    execution_date DATE NOT NULL,
    split_from DOUBLE NOT NULL,
    split_to DOUBLE NOT NULL,
    PRIMARY KEY (ticker, execution_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

