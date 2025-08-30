package polygondownloader

import (
	"context"
	"os"
	"path/filepath"

	"github.com/polygon-io/client-go/rest/models"
	"github.com/rs/zerolog/log"
)

// DownloadDividends downloads dividends for all symbols in symbols.csv
// and writes them to JSON files under <outDir>/dividends/<symbol>.json.
func (d *Downloader) DownloadDividends(ctx context.Context) error {
	outDir := filepath.Join(d.outDir, "dividends")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	for _, orig := range d.symbols {
		fileName := SafeFilename(orig)
		out := filepath.Join(outDir, fileName+".json")
		if ok, _ := fileExistsAndNotOld(out); ok {
			continue
		}

		op := func(ctx context.Context) error {
			params := models.ListDividendsParams{}.
				WithTicker(models.EQ, orig).
				WithOrder(models.Order("asc")).
				WithSort(models.Sort("ex_dividend_date"))

			iter := d.apiClient.ListDividends(ctx, params)
			var results []models.Dividend
			for iter.Next() {
				results = append(results, iter.Item())
			}
			if err := iter.Err(); err != nil {
				return err
			}
			return writeJSON(out, results)
		}

		if err := d.withRetry(ctx, op); err != nil {
			return err
		}
		log.Debug().Str("symbol", orig).Str("path", out).Msg("Downloaded dividends")
	}

	log.Info().Msg("Downloaded dividends")
	return nil
}
