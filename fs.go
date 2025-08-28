package polygondownloader

import (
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

func fileExists(p string) (bool, error) {
	st, err := os.Stat(p)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return false, nil
		}
	}

	if st.Size() == 0 {
		return false, nil
	}

	return true, nil
}

func safeFilename(s string) string {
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
