package polygondownloader

import (
	"context"
	"fmt"
	"os"
	"path/filepath"

	"github.com/polygon-io/client-go/rest/models"
	"github.com/rs/zerolog/log"
)

// DownloadTickers reads symbols from symbols.csv and fetches their ticker details from Polygon.
func (d *Downloader) DownloadTickers(ctx context.Context) error {
	// Prepare output locations
	detailsDir := filepath.Join(d.outDir, "overview")
	if err := os.MkdirAll(detailsDir, 0o755); err != nil {
		return err
	}

	// Fetch details only for the provided symbols
	for _, orig := range d.symbols {
		fileName := SafeFilename(orig)
		op := func(ctx context.Context) error {
			// If file already exists and is non-empty, skip to save API calls
			out := filepath.Join(detailsDir, fileName+".json")
			if ok, _ := fileExistsAndNotOld(out); ok {
				return nil
			}

			params := models.GetTickerDetailsParams{Ticker: orig}

			res, err := d.apiClient.GetTickerDetails(ctx, &params)
			if err != nil {
				return fmt.Errorf("GetTickerDetails %s: %w", orig, err)
			}
			log.Debug().Str("symbol", orig).Msg("Downloaded ticker details")
			// Pass a pointer so json uses pointer-receiver MarshalJSON on wrapper types.
			return writeJSON(out, &res.Results)
		}
		if err := d.withRetry(ctx, op); err != nil {
			return err
		}
	}

	return nil
}
