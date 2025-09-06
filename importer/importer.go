package importer

import (
	"context"
	"database/sql"
	"embed"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	polygondownloader "polygon-downloader"
	"polygon-downloader/importer/dividends"
	"polygon-downloader/importer/financials"
	"polygon-downloader/importer/overview"
	"polygon-downloader/importer/priceaggs"
	"polygon-downloader/importer/splits"
	"sort"
	"strings"

	_ "github.com/go-sql-driver/mysql"
)

// Config holds parameters for an import run.
type Config struct {
	DataBase    string // base data dir with aggregated files (not repacked)
	SymbolsPath string // path to symbols CSV (first column header 'Symbols')
	Types       string // comma-separated kinds to import: day_aggs_v1,minute_aggs_v1
	DBURL       string // MySQL DSN
}

// Run performs the import according to the given configuration.
func Run(cfg Config) error {
	ctx := context.Background()

	// Load symbols allowlist
	symbols, err := readSymbolsCSV(cfg.SymbolsPath)
	if err != nil {
		return fmt.Errorf("read symbols: %w", err)
	}
	if len(symbols) == 0 {
		return fmt.Errorf("no symbols found in %s", cfg.SymbolsPath)
	}
	symset := make(map[string]struct{}, len(symbols))
	for _, s := range symbols {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		symset[s] = struct{}{}
	}

	// Connect to MySQL using the DSN as-is
	db, err := sql.Open("mysql", cfg.DBURL)
	if err != nil {
		return err
	}
	defer db.Close()
	if err := db.Ping(); err != nil {
		return fmt.Errorf("mysql ping: %w", err)
	}

	if err := ensureSchema(db); err != nil {
		return fmt.Errorf("ensure schema: %w", err)
	}

	// Import company overviews (dataDir/overview)
	if err := overview.Import(ctx, db, cfg.DataBase); err != nil {
		return fmt.Errorf("overview import: %w", err)
	}
	// Import financials (dataDir/financials)
	if err := financials.Import(ctx, db, cfg.DataBase); err != nil {
		return fmt.Errorf("financials import: %w", err)
	}
	// Import splits (dataDir/splits)
	if err := splits.Import(ctx, db, cfg.DataBase); err != nil {
		return fmt.Errorf("splits import: %w", err)
	}
	// Import dividends (dataDir/dividends)
	if err := dividends.Import(ctx, db, cfg.DataBase); err != nil {
		return fmt.Errorf("dividends import: %w", err)
	}

	dataTypes, err := getDataTypes(cfg.Types)
	if err != nil {
		return err
	}

	if err := priceaggs.Import(ctx, db, cfg.DataBase, dataTypes, symset); err != nil {
		return err
	}
	return nil
}

//go:embed schema/*.sql
var schemaFS embed.FS

// ensureSchema executes all embedded schema SQL files in lexical order.
func ensureSchema(db *sql.DB) error {
	entries, err := schemaFS.ReadDir("schema")
	if err != nil {
		return err
	}
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		names = append(names, e.Name())
	}
	sort.Strings(names)
	for _, name := range names {
		b, err := schemaFS.ReadFile(filepath.Join("schema", name))
		if err != nil {
			return err
		}
		sqlText := strings.TrimSpace(string(b))
		if sqlText == "" {
			continue
		}
		if _, err := db.Exec(sqlText); err != nil {
			return fmt.Errorf("exec %s: %w", name, err)
		}
	}
	return nil
}

func getDataTypes(typesStr string) ([]string, error) {
	types := make([]string, 0)
	for _, k := range strings.Split(typesStr, ",") {
		k = strings.TrimSpace(k)
		switch k {
		case polygondownloader.DataTypeDayAggregates, polygondownloader.DataTypeMinuteAggregates:
			types = append(types, k)
		default:
			return nil, fmt.Errorf("invalid --type token: %q", k)
		}
	}
	if len(types) == 0 {
		return nil, errors.New("no valid data types specified in --type")
	}
	return types, nil
}

// readSymbolsCSV reads CSV and returns values under column header "Symbols".
func readSymbolsCSV(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	r := csv.NewReader(f)
	hdr, err := r.Read()
	if err == io.EOF {
		return nil, fmt.Errorf("%s: empty file", path)
	}
	if err != nil {
		return nil, err
	}
	symIdx := -1
	for i, h := range hdr {
		if strings.EqualFold(strings.TrimSpace(h), "Symbols") {
			symIdx = i
			break
		}
	}
	if symIdx == -1 {
		return nil, fmt.Errorf("header column 'Symbols' not found in %s", path)
	}
	var out []string
	line := 1
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		line++
		if len(rec) <= symIdx {
			return nil, fmt.Errorf("%s: empty row at line %d", path, line)
		}
		s := strings.TrimSpace(rec[symIdx])
		if s == "" {
			return nil, fmt.Errorf("%s: empty symbol at line %d", path, line)
		}
		out = append(out, s)
	}
	return out, nil
}
