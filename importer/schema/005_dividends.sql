CREATE TABLE IF NOT EXISTS dividends (
    ticker VARCHAR(32) NOT NULL,
    ex_dividend_date DATE NOT NULL,
    cash_amount DOUBLE NOT NULL,
    declaration_date DATE NULL,
    pay_date DATE NULL,
    record_date DATE NULL,
    dividend_type VARCHAR(16) NOT NULL,
    frequency INT NULL,
    PRIMARY KEY (ticker, ex_dividend_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

