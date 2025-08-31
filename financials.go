package polygondownloader

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/polygon-io/client-go/rest/models"
	"github.com/rs/zerolog/log"
)

// DownloadFinancials downloads stock financials for all symbols and writes
// them to JSON files under <outDir>/financials/<symbol>.json.
func (d *Downloader) DownloadFinancials(ctx context.Context) error {
	outDir := filepath.Join(d.outDir, "financials")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	for _, sym := range d.symbols {
		fileName := SafeFilename(sym)
		out := filepath.Join(outDir, fileName+".json")
		if ok, _ := fileExistsAndNotOld(out); ok {
			continue
		}

		op := func(ctx context.Context) error {
			params := models.ListStockFinancialsParams{}.
				WithTicker(sym).
				WithOrder("asc").
				WithSort("filing_date")

			iter := d.apiClient.VX.ListStockFinancials(ctx, params)
			var results []models.StockFinancial
			for iter.Next() {
				results = append(results, iter.Item())
			}

			if err := iter.Err(); err != nil {
				return fmt.Errorf("error listing stock financials %s: %w", sym, err)
			}

			return writeJSON(out, results)
		}

		if err := d.withRetry(ctx, op); err != nil {
			return err
		}
		log.Debug().Str("symbol", sym).Str("path", out).Msg("Downloaded financials")
	}

	log.Info().Msg("Downloaded financials")
	return nil
}
