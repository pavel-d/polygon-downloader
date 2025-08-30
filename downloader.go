package polygondownloader

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/feature/s3/manager"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	polygon "github.com/polygon-io/client-go/rest"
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

var (
	DataTypes = []string{
		DataTypeDayAggregates,
		DataTypeMinuteAggregates,
		// DataTypeTraders,
	}
)

func NewDownloader(ctx context.Context, outDir string, concurrency int) (*Downloader, error) {
	client, err := getClient(ctx)
	if err != nil {
		return nil, err
	}

	apiKey := os.Getenv("POLYGON_API_KEY")
	if apiKey == "" {
		return nil, errors.New("missing POLYGON_API_KEY in environment")
	}
	apiClient := polygon.New(apiKey)

	symbols, err := readSymbolsCSV("symbols.csv")
	if err != nil {
		return nil, err
	}

	return &Downloader{
		client:      client,
		outDir:      outDir,
		concurrency: concurrency,
		apiClient:   apiClient,
		symbols:     symbols,
	}, nil
}

type Downloader struct {
	outDir      string
	concurrency int

	client *s3.Client

	apiClient *polygon.Client

	symbols []string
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

		if err := d.withRetry(ctx, func(ctx context.Context) error {
			err := d.downloadTask(ctx, downloader, task)
			if isNotFound(err) {
				return nil
			}
			return err
		}); err != nil {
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
// withRetry retries a function on network/transient errors with exponential
// backoff and jitter. Non-network errors fail immediately.
func (d *Downloader) withRetry(ctx context.Context, fn func(context.Context) error) error {
	const maxAttempts = 5
	baseBackoff := 250 * time.Millisecond

	var lastErr error
	for attempt := 0; attempt < maxAttempts; attempt++ {
		if err := fn(ctx); err == nil {
			return nil
		} else if isNetworkError(err) && attempt < maxAttempts-1 {
			lastErr = err
			backoff := baseBackoff * time.Duration(1<<attempt)
			jitter := time.Duration(rand.Int63n(int64(backoff / 2)))
			sleep := backoff + jitter
			log.Warn().Int("attempt", attempt+1).Dur("backoff", sleep).Err(err).Msg("network error, retrying")
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(sleep):
			}
			continue
		} else {
			return err
		}
	}
	return lastErr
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

// DiscoverTasks lists S3 under monthly prefixes and returns tasks only for dates that exist.
// It avoids issuing per-day requests that may 404 on weekends/holidays.
func (d *Downloader) DiscoverTasks(ctx context.Context, dataType string, startDate, endDate time.Time) ([]DownloadTask, error) {
	// Normalize to UTC and month boundaries for prefix listing
	start := time.Date(startDate.Year(), startDate.Month(), 1, 0, 0, 0, 0, time.UTC)
	end := time.Date(endDate.Year(), endDate.Month(), 1, 0, 0, 0, 0, time.UTC)

	var tasks []DownloadTask

	for cur := start; !cur.After(end); cur = cur.AddDate(0, 1, 0) {
		y := cur.Format("2006")
		m := cur.Format("01")
		prefix := fmt.Sprintf("%s/%s/%s/%s/", MarketStock, dataType, y, m)

		var cont *string
		for {
			out, err := d.client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{
				Bucket:            aws.String(bucketName),
				Prefix:            aws.String(prefix),
				ContinuationToken: cont,
			})
			if err != nil {
				return nil, err
			}

			for _, obj := range out.Contents {
				if obj.Key == nil {
					return nil, fmt.Errorf("nil key found under prefix %s", prefix)
				}
				key := *obj.Key
				if !strings.HasPrefix(key, prefix) {
					return nil, fmt.Errorf("unexpected key outside prefix: got %s, want prefix %s", key, prefix)
				}
				if !strings.HasSuffix(key, ".csv.gz") {
					return nil, fmt.Errorf("unexpected object under %s: %s (missing .csv.gz)", prefix, key)
				}
				// Extract date part: prefix + "YYYY-MM-DD.csv.gz"
				base := strings.TrimPrefix(key, prefix)
				if len(base) != len("2006-01-02.csv.gz") {
					return nil, fmt.Errorf("unexpected filename length under %s: %s", prefix, base)
				}
				dateStr := strings.TrimSuffix(base, ".csv.gz")
				dt, err := time.Parse("2006-01-02", dateStr)
				if err != nil {
					return nil, fmt.Errorf("unexpected filename format under %s: %s: %w", prefix, base, err)
				}
				// Filter to requested range
				if dt.Before(startDate.Truncate(24*time.Hour)) || dt.After(endDate.Truncate(24*time.Hour)) {
					continue
				}
				tasks = append(tasks, DownloadTask{
					Market:   MarketStock,
					DataType: dataType,
					Date:     dt,
				})
			}

			if aws.ToBool(out.IsTruncated) && out.NextContinuationToken != nil {
				cont = out.NextContinuationToken
				continue
			}
			break
		}
	}

	return tasks, nil
}
