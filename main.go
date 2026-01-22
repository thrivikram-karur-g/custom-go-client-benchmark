package main

import (
	// Standard library
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"sync/atomic"
	"time"

	// Third-party packages
	"cloud.google.com/go/storage"
	"cloud.google.com/go/storage/experimental"
	cloudmetric "github.com/GoogleCloudPlatform/opentelemetry-operations-go/exporter/metric"
	"github.com/google/uuid"
	"github.com/googleapis/gax-go/v2"
	"go.opentelemetry.io/contrib/detectors/gcp"
	"go.opentelemetry.io/otel"
	"google.golang.org/grpc/codes"
	"go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/exemplar"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/resource"
	semconv "go.opentelemetry.io/otel/semconv/v1.26.0"
	"google.golang.org/api/option"
	"google.golang.org/grpc/status"
)

const cloudMonitoringMetricPrefix = "custom.googleapis.com/gcs-client-test/"

var allowedMetricPrefixes = []string{"fs/", "gcs/", "file_cache/", "buffered_read/", "grpc."}

/*

Sample command to run from a GCE VM:

go run . --client-protocol grpc --bucket thrivikramks_fio_test_us_west4 --read-folder-prefix "experiment.0/"

*/

var (
	maxConnsPerHost     = 0
	maxIdleConnsPerHost = 100
	serviceName         = "gcs-client-test"

	mountID = getRunMountId()

	// MiB means 1024 KiB.
	MiB = int64(1024 * 1024)

	grpcConnPoolSize = flag.Int("grpc-conn-pool-size", 1, "grpc connection pool size")

	maxRetryDuration = 30 * time.Second

	retryMultiplier = 2.0

	bucketName = flag.String("bucket", "kislayk_europe_west4", "GCS bucket name.")

	objectName      = flag.String("object-name", ".0", "Object suffix")
)

// CreateGrpcClient creates grpc client.
func CreateGrpcClient(ctx context.Context) (client *storage.Client, err error) {
	tokenSource, err := GetTokenSource(ctx, "")
	if err != nil {
		return nil, err
	}

	var clientOptions []option.ClientOption
	clientOptions = append(clientOptions,
		option.WithGRPCConnectionPool(*grpcConnPoolSize),
		option.WithTokenSource(tokenSource),
		experimental.WithGRPCBidiReads(),
	)

	return storage.NewGRPCClient(ctx, clientOptions...)
}

// ReadObject creates reader object corresponding to workerID with the help of bucketHandle.
func ReadObject(ctx context.Context, bucketHandle *storage.BucketHandle) (bytesRead int64, err error) {
	objName := *objectName

	select {
	case <-ctx.Done():
		return 0, nil
	default:
		object := bucketHandle.Object(objName)
		rc, err := object.NewReader(ctx)
		if err != nil {
			return 0, fmt.Errorf("while creating reader object: %v", err)
		}
		defer rc.Close()

		// Calls Reader.WriteTo implicitly.
		count, err := io.Copy(io.Discard, rc)
		bytesRead += count
		if err != nil {
			return bytesRead, fmt.Errorf("while reading and discarding content: %v", err)
		}
		return bytesRead, nil
	}
}

func getRunMountId() string {
	uuid := uuid.New()
	return uuid.String()
}

// SetupOTelMetricExporters sets up the metrics exporters
func SetupOTelMetricExporters(ctx context.Context, mountID string) (shutdownFn ShutdownFn) {
	var shutdownFns []ShutdownFn
	options := make([]metric.Option, 0)

	opts := setupCloudMonitoring(0)
	options = append(options, opts...)

	res, err := getResource(ctx, mountID)
	if err == nil {
		options = append(options, metric.WithResource(res))
	}

	options = append(options, metric.WithView(dropDisallowedMetricsView), metric.WithExemplarFilter(exemplar.AlwaysOffFilter))

	meterProvider := metric.NewMeterProvider(options...)

	otel.SetMeterProvider(meterProvider)

	shutdownFns = append(shutdownFns, meterProvider.Shutdown)

	return JoinShutdownFunc(shutdownFns...)
}

func JoinShutdownFunc(shutdownFns ...ShutdownFn) ShutdownFn {
	return func(ctx context.Context) error {
		var err error
		for _, fn := range shutdownFns {
			if fn == nil {
				continue
			}
			err = errors.Join(err, fn(ctx))
		}
		return err
	}
}

// dropUnwantedMetricsView is an OTel View that drops the metrics that don't match the allowed prefixes.
func dropDisallowedMetricsView(i metric.Instrument) (metric.Stream, bool) {
	s := metric.Stream{Name: i.Name, Description: i.Description, Unit: i.Unit}
	for _, prefix := range allowedMetricPrefixes {
		if strings.HasPrefix(i.Name, prefix) {
			return s, true
		}
	}
	s.Aggregation = metric.AggregationDrop{}
	return s, true
}

func setupCloudMonitoring(secs int64) []metric.Option {
	if secs <= 0 {
		return nil
	}
	options := []cloudmetric.Option{
		cloudmetric.WithMetricDescriptorTypeFormatter(metricFormatter),
	}
	exporter, err := cloudmetric.New(options...)
	if err != nil {
		return nil
	}

	// Wrap the exporter to handle permission denied errors
	wrappedExporter := &permissionAwareExporter{
		Exporter: exporter,
	}

	reader := metric.NewPeriodicReader(wrappedExporter, metric.WithInterval(time.Duration(secs)*time.Second))
	return []metric.Option{metric.WithReader(reader)}
}

// permissionAwareExporter wraps a metric.Exporter and disables itself if it encounters
// a PermissionDenied error. This prevents log spam when the environment lacks
// necessary permissions.
type permissionAwareExporter struct {
	metric.Exporter
	// disabled indicates whether the exporter has been permanently disabled.
	disabled atomic.Bool
}

func (e *permissionAwareExporter) Export(ctx context.Context, rm *metricdata.ResourceMetrics) error {
	// Check if disabled before attempting export to save resources and avoid noise.
	if e.disabled.Load() {
		return nil
	}

	err := e.Exporter.Export(ctx, rm)
	// If we get a PermissionDenied error, disable the exporter to prevent future attempts.
	if err != nil && status.Code(err) == codes.PermissionDenied {
		if e.disabled.CompareAndSwap(false, true) {
			fmt.Errorf("Disabling Cloud Monitoring exporter due to permission denied error: %v", err)
		}
	}
	return err
}

func (e *permissionAwareExporter) ForceFlush(ctx context.Context) error {
	if e.disabled.Load() {
		return nil
	}
	return e.Exporter.ForceFlush(ctx)
}

func metricFormatter(m metricdata.Metrics) string {
	return cloudMonitoringMetricPrefix + strings.ReplaceAll(m.Name, ".", "/")
}

func getResource(ctx context.Context, mountID string) (*resource.Resource, error) {
	return resource.New(ctx,
		// Use the GCP resource detector to detect information about the GCP platform
		resource.WithDetectors(gcp.NewDetector()),
		resource.WithTelemetrySDK(),
		resource.WithAttributes(
			semconv.ServiceName(serviceName),
			semconv.ServiceInstanceID(mountID),
		),
	)
}

type ShutdownFn func(ctx context.Context) error

func main() {
	flag.Parse()
	fmt.Printf("Workload start time: %s\n", time.Now().String())
	ctx := context.Background()

	var client *storage.Client
	var err error

	client, err = CreateGrpcClient(ctx)

	if err != nil {
		fmt.Printf("while creating the client: %v", err)
		os.Exit(1)
	}

	client.SetRetry(
		storage.WithBackoff(gax.Backoff{
			Max:        maxRetryDuration,
			Multiplier: retryMultiplier,
		}),
		storage.WithPolicy(storage.RetryAlways))

	// Run the trace ReadObject workload
	newCtx := context.Background()
	metricShutdownFn := SetupOTelMetricExporters(newCtx, mountID)
	defer func() {
		metricShutdownFn(newCtx)
	}()

	bucketHandle := client.Bucket(*bucketName)
	ReadObject(newCtx, bucketHandle)
}
