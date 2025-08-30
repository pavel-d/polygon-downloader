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
	"golang.org/x/sync/errgroup"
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
		dataDir     string
		concurrency int
	)

	tenYearsAgo := time.Now().AddDate(-10, 0, 0).Format("2006-01-02")
	end := time.Now().AddDate(0, 0, 0)

	flag.StringVar(&startStr, "start-date", tenYearsAgo, "Start date (YYYY-MM-DD), default 10 years ago")
	flag.StringVar(&dataDir, "data-dir", "data", "Output directory for downloaded files")
	flag.IntVar(&concurrency, "concurrency", 10, "Max concurrent downloads")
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

	downloader, err := polygondownloader.NewDownloader(ctx, dataDir, concurrency)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to init downloader")
	}

    // Run metadata fetches in parallel
    g, gctx := errgroup.WithContext(ctx)

    g.Go(func() error {
        return downloader.DownloadTickers(gctx)
    })

    g.Go(func() error {
        return downloader.DownloadSplits(gctx)
    })

    g.Go(func() error {
        return downloader.DownloadDividends(gctx)
    })

    g.Go(func() error {
        return downloader.DownloadFinancials(gctx)
    })

    if err := g.Wait(); err != nil {
        log.Fatal().Err(err).Msg("Failed ancillary downloads")
    }

	var allTasks []polygondownloader.DownloadTask
	for _, dataType := range dataTypes {
		log.Info().Str("data_type", dataType).Msg("Discovering files")
		tasks, err := downloader.DiscoverTasks(ctx, dataType, start, end)
		if err != nil {
			log.Fatal().Str("data_type", dataType).Err(err).Msg("Failed to discover tasks")
		}
		allTasks = append(allTasks, tasks...)
	}

	err = downloader.Download(ctx, allTasks, concurrency)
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
