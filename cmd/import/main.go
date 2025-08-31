package main

import (
	"flag"
	"os"
	polygondownloader "polygon-downloader"
	"polygon-downloader/importer"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

func main() {
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	var (
		dataBase    string
		symbolsPath string
		typesStr    string
		dbURL       string
	)

	flag.StringVar(&dataBase, "data-dir", "data", "Base data dir with aggregated files (not repacked)")
	flag.StringVar(&symbolsPath, "symbols", "symbols.csv", "Path to symbols CSV (first column header 'Symbols')")
	flag.StringVar(&typesStr, "type", strings.Join(polygondownloader.DataTypes, ","), "Comma-separated kinds to import: day_aggs_v1,minute_aggs_v1")
	flag.StringVar(&dbURL, "db-url", "root@tcp(127.0.0.1:3306)/stock_market_data?parseTime=true&multiStatements=true&sql_mode=STRICT_ALL_TABLES", "MySQL DSN (passed to go-sql-driver/mysql as-is)")
	flag.Parse()

	cfg := importer.Config{
		DataBase:    dataBase,
		SymbolsPath: symbolsPath,
		Types:       typesStr,
		DBURL:       dbURL,
	}
	if err := importer.Run(cfg); err != nil {
		log.Fatal().Err(err).Msg("Import failed")
	}
}
