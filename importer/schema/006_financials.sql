CREATE TABLE IF NOT EXISTS financials (
    ticker VARCHAR(32) NOT NULL,
    cik VARCHAR(32) NOT NULL,
    company_name VARCHAR(255) NOT NULL,
    start_date DATE NOT NULL,
    end_date DATE NOT NULL,
    fiscal_period VARCHAR(8) NOT NULL,
    fiscal_year VARCHAR(8) NOT NULL,
    source_filing_url VARCHAR(1024) NULL,
    source_filing_file_url VARCHAR(1024) NULL,
    financials_json LONGTEXT NOT NULL,
    PRIMARY KEY (ticker, fiscal_year, fiscal_period, end_date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;

