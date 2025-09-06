package financials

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

// Import scans baseDir/financials for JSON files, unmarshals into []models.StockFinancial,
// and upserts each record into the financials table. File name (without extension) is the ticker.
func Import(ctx context.Context, db *sql.DB, baseDir string) error {
	dir := filepath.Join(baseDir, "financials")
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
			// non-recursive: skip subdirectories
			return fs.SkipDir
		}
		if strings.HasSuffix(strings.ToLower(d.Name()), ".json") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("financials dir not found: %s", dir)
		}
		return err
	}

    for _, fp := range files {
        b, err := os.ReadFile(fp)
        if err != nil {
            return err
        }

		// Ticker is derived from filename (without extension)
		base := filepath.Base(fp)
		dot := strings.LastIndexByte(base, '.')
		ticker := base
		if dot > 0 {
			ticker = base[:dot]
		}
		ticker = strings.TrimSpace(strings.ToUpper(ticker))
		if ticker == "" {
			return fmt.Errorf("empty ticker derived from filename: %s", fp)
		}

        var items []*models.StockFinancial
        if err := json.Unmarshal(b, &items); err != nil {
            return fmt.Errorf("unmarshal %s: %w", fp, err)
        }
        imported := 0
        skippedTTM := 0
        for i, it := range items {
            // Skip trailing-twelve-month entries; they don't have a fiscal year and are not stored.
            if strings.EqualFold(strings.TrimSpace(it.FiscalPeriod), "TTM") {
                skippedTTM++
                continue
            }
            if err := upsert(ctx, db, ticker, it); err != nil {
                return fmt.Errorf("upsert %s [index %d]: %w", fp, i, err)
            }
            imported++
        }
        log.Info().
            Str("ticker", ticker).
            Str("file", fp).
            Int("imported", imported).
            Int("skipped_ttm", skippedTTM).
            Msg("Imported financials")
    }
    return nil
}

func upsert(ctx context.Context, db *sql.DB, ticker string, f *models.StockFinancial) error {
	// Required fields: ticker (provided), cik, company_name, start_date, end_date, fiscal_period, fiscal_year
	if strings.TrimSpace(f.CIK) == "" {
		return fmt.Errorf("missing required field: cik")
	}
	if strings.TrimSpace(f.CompanyName) == "" {
		return fmt.Errorf("missing required field: company_name")
	}
	if strings.TrimSpace(f.FiscalPeriod) == "" {
		return fmt.Errorf("missing required field: fiscal_period")
	}
	if strings.TrimSpace(f.FiscalYear) == "" {
		return fmt.Errorf("missing required field: fiscal_year")
	}
	// Parse required dates
	startDate, err := parseDateRequired(f.StartDate)
	if err != nil {
		return fmt.Errorf("invalid start_date: %w", err)
	}
	endDate, err := parseDateRequired(f.EndDate)
	if err != nil {
		return fmt.Errorf("invalid end_date: %w", err)
	}

	// Financials map must be present; store as JSON text
	if len(f.Financials) == 0 {
		return fmt.Errorf("missing required field: financials")
	}
	finJSON, err := json.Marshal(f.Financials)
	if err != nil {
		return fmt.Errorf("marshal financials: %w", err)
	}

	// Optional URLs: store NULL when empty
	var srcURL, srcFileURL sql.NullString
	if s := strings.TrimSpace(f.SourceFilingUrl); s != "" {
		srcURL.String, srcURL.Valid = s, true
	}
	if s := strings.TrimSpace(f.SourceFilingFileUrl); s != "" {
		srcFileURL.String, srcFileURL.Valid = s, true
	}

	const q = `INSERT INTO financials (
        ticker, cik, company_name, start_date, end_date, fiscal_period, fiscal_year,
        source_filing_url, source_filing_file_url, financials_json
    ) VALUES (?,?,?,?,?,?,?,?,?,?)
    ON DUPLICATE KEY UPDATE
        cik=VALUES(cik),
        company_name=VALUES(company_name),
        start_date=VALUES(start_date),
        end_date=VALUES(end_date),
        fiscal_period=VALUES(fiscal_period),
        fiscal_year=VALUES(fiscal_year),
        source_filing_url=VALUES(source_filing_url),
        source_filing_file_url=VALUES(source_filing_file_url),
        financials_json=VALUES(financials_json)`

	_, err = db.ExecContext(
		ctx,
		q,
		ticker,
		f.CIK,
		f.CompanyName,
		*startDate,
		*endDate,
		f.FiscalPeriod,
		f.FiscalYear,
		srcURL,
		srcFileURL,
		string(finJSON),
	)
	return err
}

// parseDateRequired parses a required date field and errors on zero/invalid.
func parseDateRequired(s string) (*time.Time, error) {
	s = strings.TrimSpace(s)
	if s == "" || s == "0001-01-01" {
		return nil, fmt.Errorf("empty date")
	}
	t, err := time.Parse("2006-01-02", s)
	if err != nil {
		return nil, err
	}
	tt := t
	return &tt, nil
}
