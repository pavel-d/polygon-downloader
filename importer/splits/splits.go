package splits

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

// Import scans baseDir/splits for JSON files, unmarshals into []models.Split,
// and upserts each record into the splits table.
func Import(ctx context.Context, db *sql.DB, baseDir string) error {
	dir := filepath.Join(baseDir, "splits")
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
			return fmt.Errorf("splits dir not found: %s", dir)
		}
		return err
	}

	for _, fp := range files {
		b, err := os.ReadFile(fp)
		if err != nil {
			return err
		}
		var items []*models.Split
		if err := json.Unmarshal(b, &items); err != nil {
			return fmt.Errorf("unmarshal %s: %w", fp, err)
		}
		for _, it := range items {
			if err := upsert(ctx, db, it); err != nil {
				return fmt.Errorf("upsert %s (%s): %w", fp, it.Ticker, err)
			}
			log.Info().Str("ticker", it.Ticker).Str("file", fp).Msg("Imported split")
		}
	}
	return nil
}

func upsert(ctx context.Context, db *sql.DB, s *models.Split) error {
	// Do not allow NULLs. Ensure non-zero execution_date.
	execDate := time.Time(s.ExecutionDate)
	if execDate.IsZero() {
		return fmt.Errorf("zero execution_date")
	}

	// Column order must match placeholders below
	const q = `INSERT INTO splits (
        ticker, execution_date, split_from, split_to
    ) VALUES (?,?,?,?)
    ON DUPLICATE KEY UPDATE
        split_from=VALUES(split_from),
        split_to=VALUES(split_to)`

	_, err := db.ExecContext(
		ctx,
		q,
		s.Ticker,
		execDate,
		s.SplitFrom,
		s.SplitTo,
	)
	return err
}
