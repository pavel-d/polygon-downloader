package priceaggs

import (
	"bufio"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	polygondownloader "polygon-downloader"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/rs/zerolog/log"
)

// Import runs the import for the provided aggregate data types.
// Supported types are day and minute aggregates.
func Import(ctx context.Context, db *sql.DB, baseDir string, dataTypes []string, symset map[string]struct{}) error {
	for _, dataType := range dataTypes {
		if err := importDataType(db, baseDir, dataType, symset); err != nil {
			return fmt.Errorf("import %s: %w", dataType, err)
		}
	}
	return nil
}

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

func importDataType(db *sql.DB, baseDir, dataType string, symset map[string]struct{}) error {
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

	tx, err := db.Begin()
	if err != nil {
		return err
	}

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

	if err := markDateImported(db, interval, fileDate); err != nil {
		return err
	}

	log.Info().Str("interval", interval).Str("date", dateStr).Int("rows", rows).Int("inserted", written).Int("skipped", skipped).Msg("Imported pack done")
	return nil
}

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

func parseDecimal(s string) (string, error) {
	s = strings.TrimSpace(s)
	if s == "" {
		return "", errors.New("empty decimal")
	}
	if _, err := strconv.ParseFloat(s, 64); err != nil {
		return "", err
	}
	return s, nil
}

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
