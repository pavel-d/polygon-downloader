package main

import (
	"bufio"
	"bytes"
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
	buf *bytes.Buffer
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
	return firstErr
}

func main() {
	// Zerolog setup similar to cmd/main.go
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	var dataBase string
	var symbolsPath string
	flag.StringVar(&dataBase, "data", "data", "Data base dir (reads day/minute aggs, writes daily/ and minute/)")
	flag.StringVar(&symbolsPath, "symbols", "symbols.csv", "Path to symbols CSV (first column header 'Symbols')")
	flag.Parse()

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

	// Repack minute aggregates
	log.Info().Str("data_dir", dataBase).Int("symbols", len(symset)).Msg("Repacking minute aggregates")
	if err := repack(dataBase, filepath.Join(dataBase, "minute"), "minute_aggs_v1", symset); err != nil {
		log.Fatal().Err(err).Msg("Minute repack failed")
	}

	// Repack daily aggregates
	log.Info().Str("data_dir", dataBase).Int("symbols", len(symset)).Msg("Repacking daily aggregates")
	if err := repack(dataBase, filepath.Join(dataBase, "daily"), "day_aggs_v1", symset); err != nil {
		log.Fatal().Err(err).Msg("Daily repack failed")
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
	writers, err := initWriters(outDir, symset)
	if err != nil {
		return err
	}
	defer closeWriters(writers)
	const tickerIdx = 0

	total := len(files)
	for idx, fp := range files {
		if err := processFile(fp, dataType, tickerIdx, symset, writers, idx, total); err != nil {
			return err
		}
	}

	// Ensure output dir exists
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	// Finalize CSV buffers, then gzip and write once to disk
	for symbol, w := range writers {
		w.csv.Flush()
		if err := w.csv.Error(); err != nil {
			return err
		}

		outPath := filepath.Join(outDir, polygondownloader.SafeFilename(symbol)+".csv.gz")
		f, err := os.Create(outPath)
		if err != nil {
			return err
		}
		gz := gzip.NewWriter(f)
		if _, err := gz.Write(w.buf.Bytes()); err != nil {
			_ = gz.Close()
			_ = f.Close()
			return err
		}
		if err := gz.Close(); err != nil {
			_ = f.Close()
			return err
		}
		if err := f.Close(); err != nil {
			return err
		}
	}

	return nil
}

// processFile handles a single compressed CSV file using defers for cleanup.
func processFile(fp, dataType string, tickerIdx int, symset map[string]struct{}, writers map[string]*outWriter, idx, total int) error {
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

	// Buffer the gzip reader to reduce Read() syscalls and decoder overhead
	br := bufio.NewReaderSize(gz, 512<<10)
	r := csv.NewReader(br)

	r.ReuseRecord = true
	hdr, err := r.Read()
	if err != nil {
		return fmt.Errorf("read header from %s: %w", fp, err)
	}
	if !headersEqual(hdr, expectedHeader) {
		return fmt.Errorf("unexpected header: got %v want %v", hdr, expectedHeader)
	}

	rows := 0
	written := 0
	skipped := 0

	// Per-section timing inside the tight loop
	var dRead, dLenCheck, dSymLookup, dWriterLookup, dWrite time.Duration

	tScanStart := time.Now()
	for {
		t0 := time.Now()
		rec, err := r.Read()
		dRead += time.Since(t0)
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read record from %s: %w", fp, err)
		}

		t0 = time.Now()
		if len(rec) != len(expectedHeader) {
			return fmt.Errorf("%s: malformed row: got %d columns, want %d", fp, len(rec), len(expectedHeader))
		}
		dLenCheck += time.Since(t0)

		t0 = time.Now()
		sym := rec[tickerIdx]
		if _, ok := symset[sym]; !ok {
			skipped++
			dSymLookup += time.Since(t0)
			continue
		}
		dSymLookup += time.Since(t0)

		rows++
		t0 = time.Now()
		w, ok := writers[sym]
		dWriterLookup += time.Since(t0)
		if !ok { // not in symbols set
			return fmt.Errorf("no writer for symbol: %s", sym)
		}

		t0 = time.Now()
		if err := w.csv.Write(rec); err != nil {
			return err
		}
		dWrite += time.Since(t0)

		written++
	}
	scanDur := time.Since(tScanStart)

	progressPct := float64(idx+1) / float64(total) * 100.0
	progressStr := fmt.Sprintf("%.2f%%", progressPct)
	log.Debug().
		Str("data_type", dataType).
		Str("date", date).
		Dur("t_scan", scanDur).
		Dur("t_read", dRead).
		Dur("t_len_check", dLenCheck).
		Dur("t_sym_lookup", dSymLookup).
		Dur("t_writer_lookup", dWriterLookup).
		Dur("t_write", dWrite).
		Int("rows_scanned", rows).
		Int("rows_written", written).
		Int("skipped", skipped).
		Str("progress", progressStr).
		Msg("Finished file")
	return nil
}

// initWriters prepares the output dir, computes ticker index from expected header,
// and creates one writer per requested symbol with the expected header.
func initWriters(outDir string, symset map[string]struct{}) (map[string]*outWriter, error) {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return nil, err
	}

	writers := make(map[string]*outWriter, len(symset))
	for sym := range symset {
		b := &bytes.Buffer{}
		ocsv := csv.NewWriter(b)
		if err := ocsv.Write(expectedHeader); err != nil {
			return nil, err
		}
		writers[sym] = &outWriter{buf: b, csv: ocsv}
	}
	log.Debug().Str("out", outDir).Int("writers", len(writers)).Msg("Initialized symbol writers")
	return writers, nil
}

// closeWriters closes all writers, ignoring errors.
func closeWriters(writers map[string]*outWriter) {
	for _, w := range writers {
		w.Close()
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
