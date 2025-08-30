package polygondownloader

import (
	"context"
	"os"
	"path/filepath"

	"github.com/polygon-io/client-go/rest/models"
	"github.com/rs/zerolog/log"
)

// DownloadSplits downloads splits for all symbols listed in symbols.csv
// and writes them to JSON files under <outDir>/splits/<symbol>.json.
func (d *Downloader) DownloadSplits(ctx context.Context) error {
	outDir := filepath.Join(d.outDir, "splits")
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	for _, orig := range d.symbols {
		fileName := SafeFilename(orig)
		out := filepath.Join(outDir, fileName+".json")
		if ok, _ := fileExistsAndNotOld(out); ok {
			continue
		}

		// Fetch all splits for this ticker, ordered by execution_date ascending
		fetch := func(ctx context.Context) error {
			params := models.ListSplitsParams{}.
				WithTicker(models.EQ, orig).
				WithOrder(models.Order("asc")).
				WithSort(models.Sort("execution_date"))

			iter := d.apiClient.ListSplits(ctx, params)
			var results []models.Split
			for iter.Next() {
				results = append(results, iter.Item())
			}
			if err := iter.Err(); err != nil {
				return err
			}

			log.Debug().Str("symbol", orig).Str("path", out).Msg("Downloaded splits")
			return writeJSON(out, results)
		}

		if err := d.withRetry(ctx, fetch); err != nil {
			return err
		}

	}

	return nil
}
