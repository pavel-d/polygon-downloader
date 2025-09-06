package dividends

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/polygon-io/client-go/rest/models"
	"github.com/rs/zerolog/log"
)

// Import scans baseDir/dividends for JSON files, unmarshals into []models.Dividend,
// and upserts each record into the dividends table.
func Import(ctx context.Context, db *sql.DB, baseDir string) error {
	dir := filepath.Join(baseDir, "dividends")
	var files []string
	// Collect *.json (non-recursive)
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path == dir {
				return nil
			}
			// keep non-recursive: skip subdirs
			return fs.SkipDir
		}
		name := strings.ToLower(d.Name())
		if strings.HasSuffix(name, ".json") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("dividends dir not found: %s", dir)
		}
		return err
	}

	for _, fp := range files {
		b, err := os.ReadFile(fp)
		if err != nil {
			return err
		}
		var items []*models.Dividend
		if err := json.Unmarshal(b, &items); err != nil {
			return fmt.Errorf("unmarshal %s: %w", fp, err)
		}
		for _, it := range items {
			if err := upsert(ctx, db, it); err != nil {
				return fmt.Errorf("upsert %s (%s): %w", fp, it.Ticker, err)
			}
			log.Info().Str("ticker", it.Ticker).Str("file", fp).Str("ex_date", it.ExDividendDate).Msg("Imported dividend")
		}
	}
	return nil
}

func upsert(ctx context.Context, db *sql.DB, d *models.Dividend) error {
	// Required fields: ticker and ex_dividend_date must be present
	if strings.TrimSpace(d.Ticker) == "" {
		return fmt.Errorf("empty ticker")
	}
	exDate, err := parseDateRequired(d.ExDividendDate)
	if err != nil {
		return err
	}

	// Optional date fields: store NULL when zero
	var declPtr, payPtr, recPtr *time.Time
	if t := time.Time(d.DeclarationDate); !t.IsZero() {
		tt := t
		declPtr = &tt
	}
	if t := time.Time(d.PayDate); !t.IsZero() {
		tt := t
		payPtr = &tt
	}
	if t := time.Time(d.RecordDate); !t.IsZero() {
		tt := t
		recPtr = &tt
	}

	// Frequency: store NULL when zero
	freq := sql.NullInt64{Int64: int64(d.Frequency), Valid: d.Frequency != 0}

	// Column order must match placeholders below
	const q = `INSERT INTO dividends (
        ticker, ex_dividend_date, cash_amount, declaration_date, pay_date, record_date, dividend_type, frequency
    ) VALUES (?,?,?,?,?,?,?,?)
    ON DUPLICATE KEY UPDATE
        cash_amount=VALUES(cash_amount),
        declaration_date=VALUES(declaration_date),
        pay_date=VALUES(pay_date),
        record_date=VALUES(record_date),
        dividend_type=VALUES(dividend_type),
        frequency=VALUES(frequency)`

	_, err = db.ExecContext(
		ctx,
		q,
		d.Ticker,
		*exDate,
		d.CashAmount,
		declPtr,
		payPtr,
		recPtr,
		d.DividendType,
		freq,
	)
	return err
}

// parseDateOptional parses YYYY-MM-DD strings; returns (nil,false) when zero or invalid.
func parseDateOptional(s string) (*time.Time, bool) {
	s = strings.TrimSpace(s)
	if s == "" || s == "0001-01-01" {
		return nil, false
	}
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return nil, false
	}
	tt := t
	return &tt, true
}

// parseDateRequired parses a required date field and errors on zero/invalid.
func parseDateRequired(s string) (*time.Time, error) {
	tt, ok := parseDateOptional(s)
	if !ok {
		return nil, fmt.Errorf("invalid or zero required date: %q", s)
	}
	return tt, nil
}
