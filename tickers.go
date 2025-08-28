package polygondownloader

import (
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"

	polygon "github.com/polygon-io/client-go/rest"
	"github.com/polygon-io/client-go/rest/models"
	"github.com/rs/zerolog/log"
)

// DownloadTickers reads symbols from symbols.csv and fetches their ticker details from Polygon.
func (d *Downloader) DownloadTickers(ctx context.Context) error {
	apiKey := os.Getenv("POLYGON_API_KEY")
	if apiKey == "" {
		return errors.New("missing POLYGON_API_KEY in environment")
	}

	// Read symbols from symbols.csv in the working directory.
	symbols, err := readSymbolsCSV("symbols.csv")
	if err != nil {
		return err
	}
	if len(symbols) == 0 {
		log.Warn().Msg("No symbols found in symbols.csv; skipping ticker details download")
		return nil
	}

	client := polygon.New(apiKey)

	// Prepare output locations
	detailsDir := filepath.Join(d.outDir, "tickers", "details")
	if err := os.MkdirAll(detailsDir, 0o755); err != nil {
		return err
	}

	// Fetch details only for the provided symbols
	for _, sym := range symbols {
		sym := strings.TrimSpace(sym)
		if sym == "" {
			continue
		}
		op := func(ctx context.Context) error {
			// If file already exists and is non-empty, skip to save API calls
			out := filepath.Join(detailsDir, safeFilename(sym)+".json")
			if ok, _ := fileExists(out); ok {
				return nil
			}
			log.Debug().Str("symbol", sym).Msg("Downloading ticker details")
			params := models.GetTickerDetailsParams{Ticker: sym}
			res, err := client.GetTickerDetails(ctx, &params)
			if err != nil {
				return err
			}
			return writeJSON(out, res.Results)
		}
		if err := d.withRetry(ctx, op); err != nil {
			return err
		}
	}
	return nil
}

// retryNetworkFunc retries op on transient network errors with exponential backoff + jitter.
func writeJSON(path string, v any) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// readSymbolsCSV reads a single-column CSV file with a header named "Symbols"
// and returns the list of symbols (trimmed, non-empty), ignoring comments.
func readSymbolsCSV(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.FieldsPerRecord = -1 // allow variable columns

	records, err := r.ReadAll()
	if err != nil {
		return nil, err
	}

	var syms []string
	start := 0
	if len(records) > 0 && len(records[0]) > 0 {
		first := strings.TrimSpace(records[0][0])
		// Trim potential BOM
		first = strings.TrimPrefix(first, "\uFEFF")
		if strings.EqualFold(first, "Symbols") {
			start = 1
		}
	}

	for i := start; i < len(records); i++ {
		row := records[i]
		if len(row) == 0 {
			continue
		}
		sym := strings.TrimSpace(row[0])
		if sym == "" || strings.HasPrefix(sym, "#") {
			continue
		}
		syms = append(syms, sym)
	}
	return syms, nil
}
