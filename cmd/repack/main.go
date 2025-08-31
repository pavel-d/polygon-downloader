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
	buf             *bytes.Buffer
	csv             *csv.Writer
	path            string
	symbol          string
	headerWritten   bool // header already persisted to file
	hasDataInBuffer bool // whether current buffer has any data rows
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

// writeHeader writes the CSV header into the current buffer if needed.
func (w *outWriter) writeHeaderIfNeeded() error {
	if !w.headerWritten {
		if err := w.csv.Write(expectedHeader); err != nil {
			return err
		}
	}
	return nil
}

// resetBuffer reinitializes the buffer and csv writer. It only writes the header
// if it hasn't been written to the destination file yet.
func (w *outWriter) resetBuffer() error {
	w.buf = &bytes.Buffer{}
	w.csv = csv.NewWriter(w.buf)
	w.hasDataInBuffer = false
	return w.writeHeaderIfNeeded()
}

// WriteRecord writes one CSV record and tracks counts.
func (w *outWriter) WriteRecord(rec []string) error {
	if err := w.csv.Write(rec); err != nil {
		return err
	}
	w.hasDataInBuffer = true
	return nil
}

// FlushToFile gzips the in-memory buffer and appends it to the destination file.
// The first flush creates/truncates the file and includes the header. Subsequent
// flushes append only data rows (no header) as an additional gzip member.
func (w *outWriter) FlushToFile() error {
	// finalize current CSV block
	w.csv.Flush()
	if err := w.csv.Error(); err != nil {
		return err
	}

	// Log flush details (pre-compression byte size)
	log.Info().
		Str("symbol", w.symbol).
		Str("path", w.path).
		Int("buf_bytes", w.buf.Len()).
		Bool("includes_header", !w.headerWritten).
		Msg("Flushing symbol buffer")

	// Ensure directory exists
	if err := os.MkdirAll(filepath.Dir(w.path), 0o755); err != nil {
		return err
	}

	// On first flush in this run, truncate any existing file to avoid duplicates
	// from previous runs. Subsequent flushes append as additional gzip members.
	flags := os.O_CREATE | os.O_WRONLY
	if !w.headerWritten {
		flags |= os.O_TRUNC
	} else {
		flags |= os.O_APPEND
	}
	f, err := os.OpenFile(w.path, flags, 0o644)
	if err != nil {
		return err
	}
	// Write this buffer as its own gzip member.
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

	// After the first persistence, mark header as written so future buffers omit it.
	w.headerWritten = true
	// Reset for next chunk
	return w.resetBuffer()
}

func main() {
	// Zerolog setup similar to cmd/main.go
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	var dataBase string
	var symbolsPath string
	var flushBytes int
	flag.StringVar(&dataBase, "data-dir", "data", "Data base dir (reads day/minute aggs, writes daily/ and minute/)")
	flag.StringVar(&symbolsPath, "symbols", "symbols.csv", "Path to symbols CSV (first column header 'Symbols')")
	flag.IntVar(&flushBytes, "flush-bytes", 5*1024*1024*1024, "Flush buffer to disk after this many bytes (per symbol); 0 disables")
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
	if err := repack(dataBase, filepath.Join(dataBase, "minute"), "minute_aggs_v1", symset, flushBytes); err != nil {
		log.Fatal().Err(err).Msg("Minute repack failed")
	}

	// Repack daily aggregates
	log.Info().Str("data_dir", dataBase).Int("symbols", len(symset)).Msg("Repacking daily aggregates")
	if err := repack(dataBase, filepath.Join(dataBase, "daily"), "day_aggs_v1", symset, flushBytes); err != nil {
		log.Fatal().Err(err).Msg("Daily repack failed")
	}

}

func repack(inBase, outDir, dataType string, symset map[string]struct{}, flushBytes int) error {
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
		if err := processFile(fp, dataType, tickerIdx, symset, writers, idx, total, flushBytes); err != nil {
			return err
		}
	}

	// Ensure output dir exists
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}
	// Final flush for remaining buffers
	for _, w := range writers {
		if !w.hasDataInBuffer {
			continue
		}
		if err := w.FlushToFile(); err != nil {
			return err
		}
	}

	return nil
}

// processFile handles a single compressed CSV file using defers for cleanup.
func processFile(fp, dataType string, tickerIdx int, symset map[string]struct{}, writers map[string]*outWriter, idx, total int, flushBytes int) error {
	tScanStart := time.Now()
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

	r := csv.NewReader(bufio.NewReader(gz))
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

	for {
		rec, err := r.Read()
		if err == io.EOF {
			break
		}
		if err != nil {
			return fmt.Errorf("read record from %s: %w", fp, err)
		}

		if len(rec) != len(expectedHeader) {
			return fmt.Errorf("%s: malformed row: got %d columns, want %d", fp, len(rec), len(expectedHeader))
		}

		sym := rec[tickerIdx]
		if _, ok := symset[sym]; !ok {
			skipped++
			continue
		}

		rows++

		w, ok := writers[sym]
		if !ok { // not in symbols set
			return fmt.Errorf("no writer for symbol: %s", sym)
		}

		if err := w.WriteRecord(rec); err != nil {
			return err
		}
		written++
	}

	// After finishing this input file, flush all symbol buffers if necessary
	if ShouldFlush(writers, flushBytes) {
		if err := Flush(writers); err != nil {
			return err
		}
	}

	scanDur := time.Since(tScanStart)
	progressPct := float64(idx+1) / float64(total) * 100.0
	progressStr := fmt.Sprintf("%.2f%%", progressPct)
	log.Debug().
		Str("data_type", dataType).
		Str("date", date).
		Dur("scan_time", scanDur).
		Int("scanned", rows).
		Int("written", written).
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
		p := filepath.Join(outDir, polygondownloader.SafeFilename(sym)+".csv.gz")
		w := &outWriter{path: p, symbol: sym}
		if err := w.resetBuffer(); err != nil {
			return nil, err
		}
		writers[sym] = w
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
	line := 1 // header already read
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

// ShouldFlush determines if current buffer should be flushed based on byte threshold.
func ShouldFlush(writers map[string]*outWriter, maxBytes int) bool {
	var totalSize int
	for _, w := range writers {
		totalSize += w.buf.Len()
	}

	return totalSize >= maxBytes
}

// ShouldFlush determines if current buffer should be flushed based on byte threshold.
func Flush(writers map[string]*outWriter) error {
	for _, w := range writers {
		if err := w.FlushToFile(); err != nil {
			return err
		}
	}

	return nil
}
