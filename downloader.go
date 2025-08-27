package polygondownloader

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/rs/zerolog/log"
	"golang.org/x/sync/errgroup"
)

const (
	bucketName  = "flatfiles"
	endpointURL = "https://files.polygon.io"
)

func NewDownloader(ctx context.Context) (*Downloader, error) {
	client, err := getClient(ctx)
	if err != nil {
		return nil, err
	}
	return &Downloader{client: client}, nil
}

type Downloader struct {
	client *s3.Client
}

func (d *Downloader) Download(ctx context.Context, outDir, market, dataType string, startDate, endDate time.Time, concurrency int) error {
	downloader := manager.NewDownloader(d.client)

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
	return false
}
