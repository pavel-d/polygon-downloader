package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
	"golang.org/x/sync/errgroup"
)

const (
	bucketName  = "flatfiles"
	endpointURL = "https://files.polygon.io"
)

const (
	MarketStock = "us_stocks_sip"
)

const (
	DataTypeDayAggregates    = "day_aggs_v1"
	DataTypeMinuteAggregates = "minute_aggs_v1"
	DataTypeTraders          = "trades_v1"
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
	end := time.Now().AddDate(0, 0, -1)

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

	client, err := getClient(ctx)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to initialise client")
	}

	for _, dataType := range dataTypes {
		err := downloadDataType(ctx, client, outDir, MarketStock, dataType, start, end, 5)
		if err != nil {
			log.Fatal().Str("data_type", dataType).Err(err).Msg("Failed to download")
		}
	}
}

func downloadDataType(ctx context.Context, client *s3.Client, outDir, market, dataType string, startDate, endDate time.Time, concurrency int) error {
	downloader := manager.NewDownloader(client)

	g, gCtx := errgroup.WithContext(ctx)
	g.SetLimit(concurrency)

	log.Info().Str("data_type", dataType).Msgf("Downloading %s", dataType)

	for d := startDate; !d.After(endDate); d = d.AddDate(0, 0, 1) {
		g.Go(func() error {
			out := localPathFor(outDir, dataType, market, d)
			ok, err := fileExists(out)
			if err != nil {
				return err
			}

			if ok {
				return nil
			}

			if err := ensureDir(out); err != nil {
				return err
			}

			f, err := os.CreateTemp(filepath.Dir(out), ".partial-*.gz")
			if err != nil {
				return err
			}
			defer func() { _ = os.Remove(f.Name()) }()

			packURL := s3KeyFor(market, dataType, d)
			_, err = downloader.Download(gCtx, f, &s3.GetObjectInput{
				Bucket: aws.String(bucketName),
				Key:    aws.String(packURL),
			})
			if err != nil {
				if isNotFound(err) {
					// object not present for this date; skip
					log.Debug().Str("data_type", dataType).Str("url", packURL).Msg("object missing, skipping")
					return nil
				}
				return err
			}

			err = os.Rename(f.Name(), out)
			if err != nil {
				return err
			}

			log.Info().Str("data_type", dataType).Str("path", out).Msgf("Downloaded %s pack", dataType)

			return nil
		})

	}

	return g.Wait()
}

func getDataTypes(typesStr string) ([]string, error) {
	dataTypes := make([]string, 0)
	for _, k := range strings.Split(typesStr, ",") {
		k = strings.TrimSpace(strings.ToLower(k))
		switch k {
		case DataTypeDayAggregates, DataTypeMinuteAggregates:
			dataTypes = append(dataTypes, k)
		default:
			return nil, fmt.Errorf("unsupported kind: %q (allowed: day, minute)", k)
		}
	}

	return dataTypes, nil
}

func getClient(ctx context.Context) (*s3.Client, error) {
	accessKey := os.Getenv("ACCESS_KEY")
	secretKey := os.Getenv("ACCESS_SECRET")
	if accessKey == "" || secretKey == "" {
		return nil, errors.New("missing ACCESS_KEY or ACCESS_SECRET in environment")
	}

	cfg := aws.Config{
		Region:      "us-east-1",
		Credentials: credentials.NewStaticCredentialsProvider(accessKey, secretKey, ""),
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint = aws.String(endpointURL)
		o.UsePathStyle = true
		o.Region = "us-east-1"
	})

	return client, nil
}

func s3KeyFor(market, dataType string, d time.Time) string {
	// Example layout: global_crypto/day_aggs_v1/2019/04/2019-04-15.csv.gz
	y := d.Format("2006")
	m := d.Format("01")
	date := d.Format("2006-01-02")
	return fmt.Sprintf("%s/%s/%s/%s/%s.csv.gz", market, dataType, y, m, date)
}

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

// isNotFound returns true if the error represents a 404/NoSuchKey from an S3-compatible endpoint.
func isNotFound(err error) bool {
	if err == nil {
		return false
	}
	var apiErr smithy.APIError
	if errors.As(err, &apiErr) {
		code := apiErr.ErrorCode()
		if code == "NoSuchKey" || code == "NotFound" {
			return true
		}
	}
	s := strings.ToLower(err.Error())
	return strings.Contains(s, "no such key") || strings.Contains(s, "statuscode: 404") || strings.Contains(s, " 404 ")
}
