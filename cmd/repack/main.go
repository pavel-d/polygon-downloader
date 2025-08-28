package main

import (
	"compress/gzip"
	"encoding/csv"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	polygondownloader "polygon-downloader"
	"sort"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

// expectedHeader defines the exact CSV columns we write and expect from inputs.
var expectedHeader = []string{
	"ticker",
	"volume",
	"open",
	"close",
	"high",
	"low",
	"window_start",
	"transactions",
}

type outWriter struct {
	f   *os.File
	gz  *gzip.Writer
	csv *csv.Writer
}

func (w *outWriter) Close() error {
	var firstErr error
	if w.csv != nil {
		w.csv.Flush()
		if err := w.csv.Error(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if w.gz != nil {
		if err := w.gz.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	if w.f != nil {
		if err := w.f.Close(); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	return firstErr
}

func main() {
	// Zerolog setup similar to cmd/main.go
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	var dataBase string
	var symbolsPath string
	var debug bool
	flag.StringVar(&dataBase, "data", "data", "Data base dir (reads day/minute aggs, writes daily/ and minute/)")
	flag.StringVar(&symbolsPath, "symbols", "symbols.csv", "Path to symbols CSV (first column header 'Symbols')")
	flag.BoolVar(&debug, "debug", false, "Enable debug logging")
	flag.Parse()

	if debug {
		zerolog.SetGlobalLevel(zerolog.DebugLevel)
	}

	// Load symbols set
	symbols, err := readSymbolsCSV(symbolsPath)
	if err != nil {
		log.Fatal().Err(err).Str("symbols", symbolsPath).Msg("Failed to read symbols")
	}
	if len(symbols) == 0 {
		log.Fatal().Str("symbols", symbolsPath).Msg("No symbols found in symbols CSV")
	}
	symset := make(map[string]struct{}, len(symbols))
	for _, s := range symbols {
		s = strings.TrimSpace(s)
		if s == "" {
			continue
		}
		symset[s] = struct{}{}
	}

	// Repack daily aggregates
	log.Info().Str("data_dir", dataBase).Int("symbols", len(symset)).Msg("Repacking daily aggregates")
	if err := repack(dataBase, filepath.Join(dataBase, "daily"), "day_aggs_v1", symset); err != nil {
		log.Fatal().Err(err).Msg("Daily repack failed")
	}
	// Repack minute aggregates
	log.Info().Str("data_dir", dataBase).Int("symbols", len(symset)).Msg("Repacking minute aggregates")
	if err := repack(dataBase, filepath.Join(dataBase, "minute"), "minute_aggs_v1", symset); err != nil {
		log.Fatal().Err(err).Msg("Minute repack failed")
	}
}

func repack(inBase, outDir, dataType string, symset map[string]struct{}) error {
	// Discover all per-day files in chronological order
	root := filepath.Join(inBase, dataType, polygondownloader.MarketStock)
	files, err := collectCSVGzFiles(root)
	if err != nil {
		return err
	}
	if len(files) == 0 {
		log.Info().Str("data_type", dataType).Str("root", root).Msg("No input files; skipping")
		return nil
	}
	writers, tickerIdx, err := initWriters(outDir, symset)
	if err != nil {
		return err
	}
	defer closeWriters(writers)

	for _, fp := range files {
		if err := processFile(fp, dataType, tickerIdx, symset, writers); err != nil {
			return err
		}
	}

	// Flush writers
	for _, w := range writers {
		w.csv.Flush()
		if err := w.csv.Error(); err != nil {
			return err
		}
	}
	return nil
}

// processFile handles a single compressed CSV file using defers for cleanup.
func processFile(fp, dataType string, tickerIdx int, symset map[string]struct{}, writers map[string]*outWriter) error {
	base := filepath.Base(fp)
	date := strings.TrimSuffix(strings.TrimSuffix(base, ".csv.gz"), ".csv")
	log.Debug().Str("data_type", dataType).Str("date", date).Str("file", fp).Msg("Processing file")

	f, err := os.Open(fp)
	if err != nil {
		return err
	}
	defer f.Close()

	gz, err := gzip.NewReader(f)
	if err != nil {
		return fmt.Errorf("open gzip %s: %w", fp, err)
	}
	defer gz.Close()

	r := csv.NewReader(gz)
	hdr, err := r.Read()
	if err != nil {
		return fmt.Errorf("read header from %s: %w", fp, err)
	}
	if !headersEqual(hdr, expectedHeader) {
		return fmt.Errorf("%s: unexpected header: got %v want %v", fp, hdr, expectedHeader)
	}

	rows := 0
	written := 0
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read record from %s: %w", fp, err)
		}
		if len(rec) == 0 {
			continue
		}
		if tickerIdx >= len(rec) {
			continue
		}
		sym := strings.TrimSpace(rec[tickerIdx])
		if _, ok := symset[sym]; !ok {
			continue
		}
		rows++
		w, ok := writers[sym]
		if !ok { // not in symbols set
			continue
		}
		if err := w.csv.Write(rec); err != nil {
			return err
		}
		written++
	}
	log.Debug().Str("data_type", dataType).Str("date", date).Int("rows_scanned", rows).Int("rows_written", written).Msg("Finished file")
	return nil
}

// initWriters prepares the output dir, computes ticker index from expected header,
// and creates one writer per requested symbol with the expected header.
func initWriters(outDir string, symset map[string]struct{}) (map[string]*outWriter, int, error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, -1, err
	}

	tickerIdx, err := headerIndex(expectedHeader, "ticker")
	if err != nil {
		return nil, -1, err
	}

	writers := make(map[string]*outWriter, len(symset))
	for sym := range symset {
		outPath := filepath.Join(outDir, safeTickerFilename(sym)+".csv.gz")
		of, err := os.Create(outPath)
		if err != nil {
			closeWriters(writers)
			return nil, -1, err
		}
		ogz := gzip.NewWriter(of)
		ocsv := csv.NewWriter(ogz)
		if err := ocsv.Write(expectedHeader); err != nil {
			ocsv.Flush()
			_ = ogz.Close()
			_ = of.Close()
			closeWriters(writers)
			return nil, -1, err
		}
		writers[sym] = &outWriter{f: of, gz: ogz, csv: ocsv}
	}
	log.Debug().Str("out", outDir).Int("writers", len(writers)).Msg("Initialized symbol writers")
	return writers, tickerIdx, nil
}

// closeWriters closes all writers, ignoring errors.
func closeWriters(writers map[string]*outWriter) {
	for _, w := range writers {
		_ = w.Close()
	}
}

// headersEqual checks if two string slices are identical element-wise.
func headersEqual(a, b []string) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

func collectCSVGzFiles(root string) ([]string, error) {
	var files []string
	// Expect layout: root/YYYY/MM/YYYY-MM-DD.csv.gz
	err := filepath.Walk(root, func(path string, info os.FileInfo, err error) error {
		if err != nil {
			return err
		}
		if info.IsDir() {
			return nil
		}
		if strings.HasSuffix(info.Name(), ".csv.gz") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(files)
	return files, nil
}

// headerIndex returns the index of a column by name (case-insensitive).
func headerIndex(header []string, name string) (int, error) {
	target := strings.ToLower(strings.TrimSpace(name))
	for i, h := range header {
		col := strings.ToLower(strings.TrimSpace(h))
		if col == target {
			return i, nil
		}
	}
	return -1, fmt.Errorf("header column not found: %s", name)
}

// safeTickerFilename keeps consistency with the library code.
func safeTickerFilename(s string) string {
	b := strings.Builder{}
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

// readSymbolsCSV uses encoding/csv; expects first column header "Symbols".
func readSymbolsCSV(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	r := csv.NewReader(f)
	r.FieldsPerRecord = -1

	// Read header and find the "Symbols" column index by name.
	hdr, err := r.Read()
	if err == io.EOF {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	symIdx, err := headerIndex(hdr, "Symbols")
	if err != nil {
		return nil, err
	}

	var out []string
	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, err
		}
		if len(rec) <= symIdx {
			continue
		}
		s := strings.TrimSpace(rec[symIdx])
		if s == "" || strings.HasPrefix(s, "#") {
			continue
		}
		out = append(out, s)
	}
	return out, nil
}

//
