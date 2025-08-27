package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	polygondownloader "polygon-downloader"
	"strings"
	"time"

	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

const (
	bucketName  = "flatfiles"
	endpointURL = "https://files.polygon.io"
)

func main() {
	ctx := context.Background()
	log.Logger = log.Output(zerolog.ConsoleWriter{Out: os.Stderr, TimeFormat: time.RFC3339})

	var (
		startStr    string
		typesStr    string
		outDir      string
		concurrency int
	)

	tenYearsAgo := time.Now().AddDate(-5, 0, 0).Format("2006-01-02")
	end := time.Now().AddDate(0, 0, 0)

	flag.StringVar(&startStr, "start-date", tenYearsAgo, "Start date (YYYY-MM-DD), default 10 years ago")
	flag.StringVar(&outDir, "out", "data", "Output directory for downloaded files")
	flag.IntVar(&concurrency, "concurrency", 8, "Max concurrent downloads")
	flag.StringVar(&typesStr, "type", "day_aggs_v1,minute_aggs_v1", "Comma-separated kinds to download: day, minute")
	flag.Parse()

	start, err := time.Parse("2006-01-02", startStr)
	if err != nil {
		log.Fatal().Err(err).Msg("invalid --start-date")
	}

	dataTypes, err := getDataTypes(typesStr)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to parse data types")
	}

	var allTasks []polygondownloader.DownloadTask
	for _, dataType := range dataTypes {
		tasks, err := polygondownloader.GetTasks(dataType, start, end)
		if err != nil {
			log.Fatal().Err(err).Msg("Failed to generate tasks")
		}

		allTasks = append(allTasks, tasks...)
	}

	downloader, err := polygondownloader.NewDownloader(ctx, outDir, concurrency)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to init downloader")
	}

	err = downloader.Download(ctx, allTasks, 5)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to download")
	}
}

func getDataTypes(typesStr string) ([]string, error) {
	dataTypes := make([]string, 0)
	for _, k := range strings.Split(typesStr, ",") {
		k = strings.TrimSpace(strings.ToLower(k))
		switch k {
		case polygondownloader.DataTypeDayAggregates, polygondownloader.DataTypeMinuteAggregates:
			dataTypes = append(dataTypes, k)
		default:
			return nil, fmt.Errorf("unsupported kind: %q (allowed: day, minute)", k)
		}
	}

	return dataTypes, nil
}
