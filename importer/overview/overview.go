package overview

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

// Import scans baseDir/overview for JSON files, unmarshals into models.Ticker,
// and upserts each record into the company_overview table.
func Import(ctx context.Context, db *sql.DB, baseDir string) error {
	dir := filepath.Join(baseDir, "overview")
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
		if strings.HasSuffix(strings.ToLower(d.Name()), ".json") {
			files = append(files, path)
		}
		return nil
	})
	if err != nil {
		if os.IsNotExist(err) {
			return fmt.Errorf("overview dir not found: %s", dir)
		}
		return err
	}

	for _, fp := range files {
		b, err := os.ReadFile(fp)
		if err != nil {
			return err
		}
		var t models.Ticker
		if err := json.Unmarshal(b, &t); err != nil {
			return fmt.Errorf("unmarshal %s: %w", fp, err)
		}
		if err := upsert(ctx, db, t); err != nil {
			return fmt.Errorf("upsert %s: %w", fp, err)
		}
		log.Info().Str("ticker", t.Ticker).Str("file", fp).Msg("Imported company overview")
	}
	return nil
}

func upsert(ctx context.Context, db *sql.DB, t models.Ticker) error {
	// Helpers for nullable date/time using zero value detection
	// No NULLs allowed: use epoch defaults when zero
	var (
		delistedUTC    time.Time
		lastUpdatedUTC time.Time
		listDate       time.Time
	)
	if time.Time(t.DelistedUTC).IsZero() {
		delistedUTC = time.Unix(0, 0).UTC()
	} else {
		delistedUTC = time.Time(t.DelistedUTC)
	}
	if time.Time(t.LastUpdatedUTC).IsZero() {
		lastUpdatedUTC = time.Unix(0, 0).UTC()
	} else {
		lastUpdatedUTC = time.Time(t.LastUpdatedUTC)
	}
	if time.Time(t.ListDate).IsZero() {
		listDate = time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC)
	} else {
		listDate = time.Time(t.ListDate)
	}

	// Column order must match placeholders below
	const q = `INSERT INTO company_overview (
        ticker, active, cik, composite_figi, currency_name, currency_symbol,
        base_currency_name, base_currency_symbol, delisted_utc, description, homepage_url,
        last_updated_utc, list_date, locale, market, market_cap, name, phone_number,
        primary_exchange, share_class_figi, share_class_shares_outstanding, sic_code, sic_description,
        ticker_root, ticker_suffix, total_employees, type, weighted_shares_outstanding, source_feed,
        address1, address2, city, postal_code, state, logo_url, icon_url
    ) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
    ON DUPLICATE KEY UPDATE
        active=VALUES(active), cik=VALUES(cik), composite_figi=VALUES(composite_figi),
        currency_name=VALUES(currency_name), currency_symbol=VALUES(currency_symbol),
        base_currency_name=VALUES(base_currency_name), base_currency_symbol=VALUES(base_currency_symbol),
        delisted_utc=VALUES(delisted_utc), description=VALUES(description), homepage_url=VALUES(homepage_url),
        last_updated_utc=VALUES(last_updated_utc), list_date=VALUES(list_date), locale=VALUES(locale), market=VALUES(market),
        market_cap=VALUES(market_cap), name=VALUES(name), phone_number=VALUES(phone_number), primary_exchange=VALUES(primary_exchange),
        share_class_figi=VALUES(share_class_figi), share_class_shares_outstanding=VALUES(share_class_shares_outstanding),
        sic_code=VALUES(sic_code), sic_description=VALUES(sic_description), ticker_root=VALUES(ticker_root), ticker_suffix=VALUES(ticker_suffix),
        total_employees=VALUES(total_employees), type=VALUES(type), weighted_shares_outstanding=VALUES(weighted_shares_outstanding),
        source_feed=VALUES(source_feed), address1=VALUES(address1), address2=VALUES(address2), city=VALUES(city), postal_code=VALUES(postal_code),
        state=VALUES(state), logo_url=VALUES(logo_url), icon_url=VALUES(icon_url)`

	_, err := db.ExecContext(
		ctx,
		q,
		t.Ticker,
		t.Active,
		t.CIK,
		t.CompositeFIGI,
		t.CurrencyName,
		t.CurrencySymbol,
		t.BaseCurrencyName,
		t.BaseCurrencySymbol,
		delistedUTC,
		t.Description,
		t.HomepageURL,
		lastUpdatedUTC,
		listDate,
		t.Locale,
		t.Market,
		t.MarketCap,
		t.Name,
		t.PhoneNumber,
		t.PrimaryExchange,
		t.ShareClassFIGI,
		t.ShareClassSharesOutstanding,
		t.SICCode,
		t.SICDescription,
		t.TickerRoot,
		t.TickerSuffix,
		t.TotalEmployees,
		t.Type,
		t.WeightedSharesOutstanding,
		t.SourceFeed,
		t.Address.Address1,
		t.Address.Address2,
		t.Address.City,
		t.Address.PostalCode,
		t.Address.State,
		t.Branding.LogoURL,
		t.Branding.IconURL,
	)
	return err
}
