package polygondownloader

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
)

func localPathFor(baseOut, market, dataType string, d time.Time) string {
	y := d.Format("2006")
	m := d.Format("01")
	date := d.Format("2006-01-02")
	return filepath.Join(baseOut, market, dataType, y, m, fmt.Sprintf("%s.csv.gz", date))
}

func ensureDir(p string) error {
	return os.MkdirAll(filepath.Dir(p), 0o755)
}

func fileExistsAndNotOld(path string) (bool, error) {
	st, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
	}

	if st.Size() == 0 {
		return false, nil
	}

	return st.ModTime().After(time.Now().Add(-7 * time.Hour * 24)), nil
}

func fileExists(path string) (bool, error) {
	st, err := os.Stat(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
	}

	if st.Size() == 0 {
		return false, nil
	}

	st.ModTime()

	return true, nil
}

func SafeFilename(s string) string {
	b := strings.Builder{}
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	return b.String()
}

func writeJSON[T any](path string, v T) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// readSymbolsCSV reads a single-column CSV file with a header named "Symbols"
// and returns the list of symbols (trimmed, non-empty), ignoring comments.
func readSymbolsCSV(path string) ([]string, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()

	r := csv.NewReader(f)

	records, err := r.ReadAll()
	if err != nil {
		return nil, err
	}

	var syms []string
	start := 0
	if len(records) > 0 && len(records[0]) > 0 {
		first := strings.TrimSpace(records[0][0])
		if strings.EqualFold(first, "Symbols") {
			start = 1
		}
	}

	for i := start; i < len(records); i++ {
		row := records[i]
		if len(row) == 0 {
			return nil, fmt.Errorf("symbols.csv: empty row at line %d", i+1)
		}
		sym := strings.TrimSpace(row[0])
		if sym == "" {
			return nil, fmt.Errorf("symbols.csv: empty symbol at line %d", i+1)
		}
		syms = append(syms, sym)
	}
	return syms, nil
}
