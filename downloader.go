package polygondownloader

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	"github.com/rs/zerolog/log"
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

func NewDownloader(ctx context.Context, outDir string, concurrency int) (*Downloader, error) {
	client, err := getClient(ctx)
	if err != nil {
		return nil, err
	}
	return &Downloader{client: client, outDir: outDir, concurrency: concurrency}, nil
}

type Downloader struct {
	outDir      string
	concurrency int

	client *s3.Client
}

func (d *Downloader) Download(ctx context.Context, tasks []DownloadTask, concurrency int) error {
	// Derive a cancellable context so we can stop workers on first hard error.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	tasksChan := make(chan DownloadTask)
	errCh := make(chan error, 1) // capture first error

	var wg sync.WaitGroup
	wg.Add(concurrency)
	for i := 0; i < concurrency; i++ {
		go d.worker(ctx, &wg, tasksChan, errCh)
	}

	// Feed tasks then close the channel.
	go func() {
		defer close(tasksChan)
		for _, t := range tasks {
			select {
			case <-ctx.Done():
				return
			case tasksChan <- t:
			}
		}
	}()

	// Wait for workers or error.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case err := <-errCh:
		// Cancel remaining work and wait for workers to exit.
		cancel()
		<-done
		return err
	}
}

func (d *Downloader) worker(ctx context.Context, wg *sync.WaitGroup, tasksChan chan DownloadTask, errCh chan<- error) {
	downloader := manager.NewDownloader(d.client)

	defer wg.Done()

	for task := range tasksChan {
		// Respect cancellation early
		select {
		case <-ctx.Done():
			return
		default:
		}

		err := d.withRetry(ctx, downloader, task, d.downloadTask)
		if err != nil {
			// send first error only
			select {
			case errCh <- err:
			default:
			}
			return
		}
	}
}

func (d *Downloader) downloadTask(ctx context.Context, downloader *manager.Downloader, task DownloadTask) error {
	out := localPathFor(d.outDir, task.DataType, task.Market, task.Date)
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

	packURL := s3KeyFor(task.Market, task.DataType, task.Date)

	_, err = downloader.Download(ctx, f, &s3.GetObjectInput{
		Bucket: aws.String(bucketName),
		Key:    aws.String(packURL),
	})
	if err != nil {
		if isNotFound(err) {
			// object not present for this date; skip
			log.Debug().Str("data_type", task.DataType).Str("url", packURL).Msg("object missing, skipping")
			return nil
		}

		log.Warn().Str("data_type", task.DataType).Str("url", packURL).Msg("Error downloading file")
		return err
	}

	err = os.Rename(f.Name(), out)
	if err != nil {
		return err
	}

	log.Info().Str("data_type", task.DataType).Str("path", out).Msgf("Downloaded %s pack", task.DataType)

	return nil
}

// withRetry wraps a task function (e.g., downloadTask) with retry-on-network-errors.
// It retries only transient network failures using exponential backoff with jitter
// and treats NotFound as a successful skip. Non-network errors fail immediately.
func (d *Downloader) withRetry(
	ctx context.Context,
	downloader *manager.Downloader,
	task DownloadTask,
	fn func(context.Context, *manager.Downloader, DownloadTask) error,
) error {
	const maxAttempts = 5
	baseBackoff := 250 * time.Millisecond

	for attempt := 0; attempt < maxAttempts; attempt++ {
		err := fn(ctx, downloader, task)
		if err == nil {
			return nil
		}
		if isNotFound(err) {
			return nil
		}

		// Decide whether to retry
		if isNetworkError(err) && attempt < maxAttempts-1 {
			// Backoff with jitter
			backoff := baseBackoff * time.Duration(1<<attempt)
			jitter := time.Duration(rand.Int63n(int64(backoff / 2)))
			sleep := backoff + jitter
			log.Warn().Str("data_type", task.DataType).Int("attempt", attempt+1).Dur("backoff", sleep).Err(err).Msg("network error, retrying")
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(sleep):
			}
			continue
		}

		// Non-network error or retries exhausted: fail hard
		return err
	}

	return nil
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

// isNetworkError returns true for transport-level errors considered transient.
func isNetworkError(err error) bool {
	if err == nil {
		return false
	}

	// AWS smithy transport send error (e.g., connection reset, timeouts)
	var sendErr *smithyhttp.RequestSendError
	if errors.As(err, &sendErr) {
		return true
	}

	// Underlying net errors (temporary/timeouts)
	var nerr net.Error
	if errors.As(err, &nerr) {
		if nerr.Timeout() || nerr.Temporary() {
			return true
		}
	}

	// Context-related transient cases
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}

	return false
}
