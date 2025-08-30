package main

import (
	"bufio"
	"compress/gzip"
	"database/sql"
	"encoding/csv"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	polygondownloader "polygon-downloader"
	"sort"
	"strconv"
	"strings"
	"time"

	_ "github.com/go-sql-driver/mysql"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

// CSV header expected in aggregated Polygon flatfiles
var expectedHeader = []string{
	"ticker",
	"volume",
	"open",
	"close",
	"high",
	"low",
	"window_start",
	"transactions",
}

func main() {
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	var (
		dataBase    string
		symbolsPath string
		typesStr    string
		dbURL       string
	)

	flag.StringVar(&dataBase, "data", "data", "Base data dir with aggregated files (not repacked)")
	flag.StringVar(&symbolsPath, "symbols", "symbols.csv", "Path to symbols CSV (first column header 'Symbols')")
	flag.StringVar(&typesStr, "type", strings.Join(polygondownloader.DataTypes, ","), "Comma-separated kinds to import: day_aggs_v1,minute_aggs_v1")
	flag.StringVar(&dbURL, "db-url", "root@tcp(127.0.0.1:3306)/polygon?parseTime=true&multiStatements=true&sql_mode=STRICT_ALL_TABLES", "MySQL DSN (passed to go-sql-driver/mysql as-is)")
	flag.Parse()

	// Load symbols allowlist
	symbols, err := readSymbolsCSV(symbolsPath)
	if err != nil {
		log.Fatal().Err(err).Str("symbols", symbolsPath).Msg("Failed to read symbols.csv")
	}
	if len(symbols) == 0 {
		log.Fatal().Str("symbols", symbolsPath).Msg("No symbols found in symbols.csv")
	}
	symset := make(map[string]struct{}, len(symbols))
	for _, s := range symbols {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		symset[s] = struct{}{}
	}

	// Connect to MySQL using the DSN as-is
	db, err := sql.Open("mysql", dbURL)
	if err != nil {
		log.Fatal().Err(err).Msg("Open MySQL")
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		log.Fatal().Err(err).Msg("MySQL ping failed")
	}

	if err := ensureSchema(db); err != nil {
		log.Fatal().Err(err).Msg("Ensure schema failed")
	}

	dataTypes, err := getDataTypes(typesStr)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to parse --type")
	}

	for _, dataType := range dataTypes {
		if err := importDataType(db, dataBase, dataType, symset); err != nil {
			log.Fatal().Err(err).Str("data_type", dataType).Msg("Import failed")
		}
	}
}

func ensureSchema(db *sql.DB) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS price_aggs (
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
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;`,
		`CREATE TABLE IF NOT EXISTS imports (
            bar_interval VARCHAR(10) NOT NULL,
            trade_date DATE NOT NULL,
            imported_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            PRIMARY KEY (bar_interval, trade_date)
        ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;`,
	}
	for _, stmt := range stmts {
		if _, err := db.Exec(stmt); err != nil {
			return err
		}
	}
	return nil
}

func getDataTypes(typesStr string) ([]string, error) {
	types := make([]string, 0)
	for _, k := range strings.Split(typesStr, ",") {
		k = strings.TrimSpace(k)
		switch k {
		case polygondownloader.DataTypeDayAggregates, polygondownloader.DataTypeMinuteAggregates:
			types = append(types, k)
		default:
			return nil, fmt.Errorf("invalid --type token: %q", k)
		}
	}
	if len(types) == 0 {
		return nil, errors.New("no valid data types specified in --type")
	}
	return types, nil
}

func importDataType(db *sql.DB, baseDir, dataType string, symset map[string]struct{}) error {
	// Downloader currently stores as baseDir/<dataType>/<market>/YYYY/MM/...
	// Match that layout to locate aggregated packs.
	root := filepath.Join(baseDir, dataType, polygondownloader.MarketStock)
	files, err := collectCSVGzFiles(root)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		return fmt.Errorf("no input files found under %s", root)
	}
	sort.Strings(files)
	interval := intervalFor(dataType)
	for _, fp := range files {
		if err := importFile(db, fp, interval, symset); err != nil {
			return err
		}
	}
	return nil
}

func intervalFor(dataType string) string {
	switch dataType {
	case polygondownloader.DataTypeDayAggregates:
		return polygondownloader.BarIntervalDay
	case polygondownloader.DataTypeMinuteAggregates:
		return polygondownloader.BarIntervalMinute
	default:
		return dataType
	}
}

func importFile(db *sql.DB, path string, interval string, symset map[string]struct{}) error {
	base := filepath.Base(path)
	dateStr := strings.TrimSuffix(strings.TrimSuffix(base, ".csv.gz"), ".csv")
	fileDate, err := time.Parse("2006-01-02", dateStr)
	if err != nil {
		return fmt.Errorf("unexpected filename, want YYYY-MM-DD.csv.gz: %s", base)
	}
	// Skip whole file if already imported for this interval+date
	imported, err := isDateImported(db, interval, fileDate)
	if err != nil {
		return err
	}
	if imported {
		log.Info().Str("interval", interval).Str("date", dateStr).Msg("Already imported; skipping file")
		return nil
	}

	log.Info().Str("interval", interval).Str("date", dateStr).Msg("Importing pack")

	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("open gzip %s: %w", path, err)
	}
	defer gz.Close()
	r := csv.NewReader(bufio.NewReader(gz))
	r.ReuseRecord = true

	hdr, err := r.Read()
	if err != nil {
		return fmt.Errorf("read header %s: %w", path, err)
	}
	if !headersEqual(hdr, expectedHeader) {
		return fmt.Errorf("unexpected header in %s: got %v want %v", path, hdr, expectedHeader)
	}

	// No per-symbol meta; we import rows for allowed symbols only

	tx, err := db.Begin()
	if err != nil {
		return err
	}

	// Counters

	const tickerIdx = 0
	const volIdx = 1
	const openIdx = 2
	const closeIdx = 3
	const highIdx = 4
	const lowIdx = 5
	const startIdx = 6
	const txIdx = 7

	rows := 0
	written := 0
	skipped := 0

	// Batch buffer for efficient multi-row insert
	type recRow struct {
		sym     string
		startNS int64
		vol     int64
		openV   string
		closeV  string
		highV   string
		lowV    string
		txs     int64
	}
	const batchSize = 500
	batch := make([]recRow, 0, batchSize)

	flush := func() error {
		if len(batch) == 0 {
			return nil
		}
		var sb strings.Builder
		sb.WriteString("INSERT IGNORE INTO price_aggs (window_start_ns, bar_interval, ticker, volume, open, close, high, low, transactions) VALUES ")
		args := make([]any, 0, len(batch)*9)
		for i, r := range batch {
			if i > 0 {
				sb.WriteString(",")
			}
			sb.WriteString("(?, ?, ?, ?, ?, ?, ?, ?, ?)")
			args = append(args, r.startNS, interval, r.sym, r.vol, r.openV, r.closeV, r.highV, r.lowV, r.txs)
		}
		res, err := tx.Exec(sb.String(), args...)
		if err != nil {
			return err
		}
		if n, _ := res.RowsAffected(); n > 0 {
			written += int(n)
		}
		batch = batch[:0]
		return nil
	}

	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("read record from %s: %w", path, err)
		}
		rows++
		if len(rec) != len(expectedHeader) {
			_ = tx.Rollback()
			return fmt.Errorf("%s: malformed row: got %d columns, want %d", path, len(rec), len(expectedHeader))
		}

		sym := rec[tickerIdx]
		if _, ok := symset[sym]; !ok {
			skipped++
			continue
		}

		vol, err := parseInt64(rec[volIdx])
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("volume parse: %w", err)
		}
		openV, err := parseDecimal(rec[openIdx])
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("open parse: %w", err)
		}
		closeV, err := parseDecimal(rec[closeIdx])
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("close parse: %w", err)
		}
		highV, err := parseDecimal(rec[highIdx])
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("high parse: %w", err)
		}
		lowV, err := parseDecimal(rec[lowIdx])
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("low parse: %w", err)
		}
		startNS, err := parseInt64(rec[startIdx])
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("window_start parse: %w", err)
		}
		txs, err := parseInt64(rec[txIdx])
		if err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("transactions parse: %w", err)
		}

		batch = append(batch, recRow{sym: sym, startNS: startNS, vol: vol, openV: openV, closeV: closeV, highV: highV, lowV: lowV, txs: txs})
		if len(batch) >= batchSize {
			if err := flush(); err != nil {
				_ = tx.Rollback()
				return err
			}
		}
	}

	if err := flush(); err != nil {
		_ = tx.Rollback()
		return err
	}

	if err := tx.Commit(); err != nil {
		return err
	}

	// Mark the whole date as imported (idempotent)
	if err := markDateImported(db, interval, fileDate); err != nil {
		return err
	}

	log.Info().Str("interval", interval).Str("date", dateStr).Int("rows", rows).Int("inserted", written).Int("skipped", skipped).Msg("Imported pack done")
	return nil
}

// isDateImported returns true if we've already imported the pack for interval+date
func isDateImported(db *sql.DB, interval string, date time.Time) (bool, error) {
	var one int
	err := db.QueryRow(
		"SELECT 1 FROM imports WHERE bar_interval=? AND trade_date=? LIMIT 1",
		interval, date.Format("2006-01-02"),
	).Scan(&one)
	if err == sql.ErrNoRows {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// markDateImported inserts a single row into imports for interval+date (idempotent)
func markDateImported(db *sql.DB, interval string, date time.Time) error {
	_, err := db.Exec(
		"INSERT IGNORE INTO imports (bar_interval, trade_date) VALUES (?, ?)",
		interval, date.Format("2006-01-02"),
	)
	return err
}

func parseInt64(s string) (int64, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return 0, errors.New("empty int")
	}
	return strconv.ParseInt(s, 10, 64)
}

// We keep prices as DECIMAL in DB; pass as string to driver.
func parseDecimal(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", errors.New("empty decimal")
	}
	// Basic validation
	if _, err := strconv.ParseFloat(s, 64); err != nil {
		return "", err
	}
	return s, nil
}

// collectCSVGzFiles finds files like YYYY/MM/YYYY-MM-DD.csv.gz under root
func collectCSVGzFiles(root string) ([]string, error) {
	var files []string
	if _, err := os.Stat(root); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return files, nil
		}
		return nil, err
	}
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		if strings.HasSuffix(info.Name(), ".csv.gz") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

// headersEqual checks if two string slices are identical element-wise.
func headersEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// readSymbolsCSV reads CSV and returns values under column header "Symbols".
func readSymbolsCSV(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	hdr, err := r.Read()
	if err == io.EOF {
		return nil, fmt.Errorf("%s: empty file", path)
	}
	if err != nil {
		return nil, err
	}
	symIdx := -1
	for i, h := range hdr {
		if strings.EqualFold(strings.TrimSpace(h), "Symbols") {
			symIdx = i
			break
		}
	}
	if symIdx == -1 {
		return nil, fmt.Errorf("header column 'Symbols' not found in %s", path)
	}
	var out []string
	line := 1
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		line++
		if len(rec) <= symIdx {
			return nil, fmt.Errorf("%s: empty row at line %d", path, line)
		}
		s := strings.TrimSpace(rec[symIdx])
		if s == "" {
			return nil, fmt.Errorf("%s: empty symbol at line %d", path, line)
		}
		out = append(out, s)
	}
	return out, nil
}
