package polygondownloader

import (
	"context"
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
		if ok, _ := fileExists(out); ok {
			continue
		}

		op := func(ctx context.Context) error {
			params := models.ListStockFinancialsParams{}
			params.WithTicker(sym).
				WithOrder(models.Order("asc")).
				WithSort(models.Sort("filing_date"))

			iter := d.apiClient.VX.ListStockFinancials(ctx, &params)
			var results []models.StockFinancial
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
		log.Info().Str("symbol", sym).Str("path", out).Msg("Downloaded financials")
	}
	return nil
}
