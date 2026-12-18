package kinesisexporter

import (
	"cmp"
	"context"
	jsonv2 "encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/kinesis"
	"github.com/aws/aws-sdk-go-v2/service/kinesis/types"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

var (
	errSendNoStreamNameOr = errors.New("send: no StreamName or StreamArn provided")
	errSend               = errors.New("send")
)

var _ exporter.Exporter = &Exporter{}

const (
	// Mb is the number of bytes in a megabyte.
	//nolint:varnamelen // exported constant kept for compatibility
	Mb = 1024 * 1024

	// Kinesis PutRecords limits: 500 records and 5 MiB per call.
	maxRecordsPerCall = 500
	maxBytesPerCall   = 5 * Mb

	maxAttempts        = 3
	defaultBaseBackoff = 100 * time.Millisecond
	defaultMaxBackoff  = 2 * time.Second
)

// defaultKey is the partition key of a feature event, as GO Feature Flag uses it (one shard takes them all).
const defaultKey = "default"

// maxPartitionKey is the longest partition key that Kinesis takes (256 characters). A flag key has no bound of its own
// in the flag file, so the default key is cut to this many bytes, at the end of a character: a key that is short in
// bytes is short in characters.
const maxPartitionKey = 256

// DefaultPartitionKey is the partition key function used when none is configured. A feature event has the key
// "default", as in GO Feature Flag. A usage record has the key of its flag, or the name of its flag set when the key is
// empty, so that the records spread over the shards even with one flag set (a usage record is an aggregate: the order
// of the records of different flags does not matter); "default" is the key of a record that has neither (Kinesis
// refuses an empty key). A key longer than Kinesis takes is cut at a character boundary.
func DefaultPartitionKey(_ context.Context, event exporter.ExportableEvent) string {
	usage, isUsage := event.(*exporter.UsageEvent)
	if !isUsage {
		return defaultKey
	}

	key := cmp.Or(usage.Key, usage.FlagSet, defaultKey)
	if len(key) <= maxPartitionKey {
		return key
	}

	end := maxPartitionKey
	for end > 0 && !utf8.RuneStart(key[end]) {
		end--
	}

	if end == 0 {
		// a key of continuation bytes only (invalid UTF-8) has no boundary: Kinesis refuses an empty key
		return defaultKey
	}

	return key[:end]
}

// Exporter sends evaluation events to Amazon Kinesis.
type Exporter struct {
	client *kinesis.Client
	// AwsConfig is the AWS SDK configuration object we will use to
	// upload your exported data files.
	AwsConfig *aws.Config
	Settings  *Settings
	// Format is the output format you want in your exported file.
	// Available format are JSON, CSV and Parquet.
	// Default: JSON
	Format string
	// kinesis.Options is a list of functional options to configure the Kinesis client.
	// Provide additional functional options to further configure the behavior of the client,
	// such as changing the client's endpoint or adding custom middleware behavior.
	// For more information about the options, please check:
	// https://pkg.go.dev/github.com/aws/aws-sdk-go-v2/service/kinesis#Options
	KinesisOptions []func(*kinesis.Options)
	// initMu guards the initialisation, which is retried by the next call until it has succeeded.
	initMu   sync.Mutex
	initDone bool
	// BaseBackoff is the longest pause after the first failed attempt to send the records Kinesis rejected; the
	// pause doubles with each attempt up to MaxBackoff, with full jitter. Default: 100ms.
	BaseBackoff time.Duration
	// MaxBackoff caps the pause between two attempts. Default: 2s.
	MaxBackoff time.Duration
}

// PartitionKeyFunc returns the partition key of an evaluation event.
type PartitionKeyFunc = func(context.Context, exporter.ExportableEvent) string

// Settings holds the configuration of the Kinesis exporter.
type Settings struct {
	StreamName      *string
	StreamArn       *string
	PartitionKey    PartitionKeyFunc
	ExplicitHashKey *string
}

// Option changes the settings of the Kinesis exporter.
type Option = func(Settings) Settings

// WithPartitionKey sets the function that computes the partition key of an event. The function must return 1 to 256
// characters: the cut of DefaultPartitionKey is not applied to its result.
func WithPartitionKey(partitionKey PartitionKeyFunc) Option {
	return func(s Settings) Settings {
		s.PartitionKey = partitionKey

		return s
	}
}

// WithExplicitHashKey sets the explicit hash key of the records.
func WithExplicitHashKey(hashKey string) Option {
	return func(s Settings) Settings {
		s.ExplicitHashKey = &hashKey

		return s
	}
}

// WithStreamName sets the name of the Kinesis stream.
func WithStreamName(streamName string) Option {
	return func(settings Settings) Settings {
		if streamName == "" {
			return settings
		}

		settings.StreamArn = nil
		settings.StreamName = &streamName

		return settings
	}
}

// WithStreamArn sets the ARN of the Kinesis stream.
func WithStreamArn(streamArn string) Option {
	return func(settings Settings) Settings {
		if streamArn == "" {
			return settings
		}

		settings.StreamArn = &streamArn
		settings.StreamName = nil

		return settings
	}
}

// NewSettings returns the Kinesis exporter settings with the options applied.
func NewSettings(options ...Option) *Settings {
	settings := Settings{
		StreamName:      nil,
		StreamArn:       nil,
		PartitionKey:    DefaultPartitionKey,
		ExplicitHashKey: nil,
	}
	for _, option := range options {
		settings = option(settings)
	}

	return &settings
}

// Export sends the events to Kinesis.
func (e *Exporter) Export(
	ctx context.Context,
	featureEvents []exporter.ExportableEvent,
) error {
	logger := logctx.From(ctx)

	err := e.initializeProducer(ctx)
	if err != nil {
		return fmt.Errorf("writer: %w", err)
	}

	records := make([]types.PutRecordsRequestEntry, 0, len(featureEvents))

	for _, event := range featureEvents {
		formattedEvent, formatMessageErr := e.formatMessage(event)
		if formatMessageErr != nil {
			return fmt.Errorf("format: %w", formatMessageErr)
		}

		partitionKey := e.Settings.PartitionKey(ctx, event)

		// a record is its data and its partition key: 1 MiB at most together
		if recordSize := len(formattedEvent) + len(partitionKey); recordSize > Mb {
			logger.ErrorContext(ctx, "format: Event is too large, skipping", slog.Int("size", recordSize))
			exporter.ReportSkipped(ctx, 1)

			continue
		}

		records = append(records, types.PutRecordsRequestEntry{
			Data:            formattedEvent,
			PartitionKey:    &partitionKey,
			ExplicitHashKey: e.Settings.ExplicitHashKey,
		})
	}

	input := &kinesis.PutRecordsInput{}

	switch {
	case e.Settings.StreamArn != nil:
		input.StreamARN = e.Settings.StreamArn
	case e.Settings.StreamName != nil:
		input.StreamName = e.Settings.StreamName
	default:
		return errSendNoStreamNameOr
	}

	if len(records) == 0 {
		// nothing to send
		return nil
	}

	var errs []error

	for _, chunk := range chunkRecords(records) {
		chunkInput := *input
		chunkInput.Records = chunk

		sendChunkErr := e.sendChunk(ctx, &chunkInput)
		if sendChunkErr != nil {
			if ctx.Err() != nil {
				return sendChunkErr
			}

			errs = append(errs, sendChunkErr)
		}
	}

	return errors.Join(errs...)
}

// chunkRecords splits records into groups that respect the PutRecords limits
// (500 records and 5 MiB per call, partition keys included in the size).
func chunkRecords(records []types.PutRecordsRequestEntry) [][]types.PutRecordsRequestEntry {
	var chunks [][]types.PutRecordsRequestEntry

	newChunk := func() []types.PutRecordsRequestEntry {
		return make([]types.PutRecordsRequestEntry, 0, min(len(records), maxRecordsPerCall))
	}
	current := newChunk()
	size := 0

	for _, r := range records {
		recSize := len(r.Data) + len(aws.ToString(r.PartitionKey))
		if len(current) > 0 && (len(current) >= maxRecordsPerCall || size+recSize > maxBytesPerCall) {
			chunks = append(chunks, current)
			current, size = newChunk(), 0
		}

		current = append(current, r)
		size += recSize
	}

	if len(current) > 0 {
		chunks = append(chunks, current)
	}

	return chunks
}

// rejectedRecords returns the records of pending that are not confirmed as delivered, together
// with the matching result entries (when available, for error reporting).
//
// A record is only considered delivered when its own positional result entry carries a
// SequenceNumber and no error. The aggregate FailedRecordCount is deliberately ignored: it is
// optional in the SDK and can contradict the per-record results. When the response cannot be
// matched to the request (nil output, or a different number of results) nothing can be
// confirmed, so every record is treated as failed and resent (at-least-once).
func rejectedRecords(
	pending []types.PutRecordsRequestEntry,
	output *kinesis.PutRecordsOutput,
) ([]types.PutRecordsRequestEntry, []types.PutRecordsResultEntry) {
	if output == nil || len(output.Records) != len(pending) {
		unknown := types.PutRecordsResultEntry{
			ErrorCode:    aws.String("UnverifiableResponse"),
			ErrorMessage: aws.String("response does not match the request"),
		}

		failures := make([]types.PutRecordsResultEntry, len(pending))
		for i := range failures {
			failures[i] = unknown
		}

		return pending, failures
	}

	var (
		retry    []types.PutRecordsRequestEntry
		failures []types.PutRecordsResultEntry
	)

	for i, res := range output.Records {
		if res.ErrorCode == nil && res.ErrorMessage == nil && res.SequenceNumber != nil {
			continue
		}

		retry = append(retry, pending[i])
		failures = append(failures, res)
	}

	return retry, failures
}

func distinctCodes(failures []types.PutRecordsResultEntry) string {
	set := map[string]struct{}{}

	for _, f := range failures {
		code := aws.ToString(f.ErrorCode)
		if code == "" {
			code = "Unknown"
		}

		set[code] = struct{}{}
	}

	codes := slices.Sorted(maps.Keys(set))

	return strings.Join(codes, ", ")
}

// IsBulk returns false: this exporter sends each event on its own as a Kinesis record, it does not batch events.
func (*Exporter) IsBulk() bool {
	return false
}

// backoff returns an exponential delay with full jitter for the given attempt (1-based). The schedule is
// [poller.Backoff.Delay]; the jitter stays here because [poller.Backoff.Wait] spreads over [0, d) from a float, while
// this one draws an integer in [1, d] (never a zero pause), and the wire behaviour must not change.
func (e *Exporter) backoff(attempt int) time.Duration {
	base, ceiling := e.BaseBackoff, e.MaxBackoff
	if base <= 0 {
		base = defaultBaseBackoff
	}

	if ceiling <= 0 {
		ceiling = defaultMaxBackoff
	}

	d := poller.Backoff{Base: base, Max: ceiling}.Delay(attempt)

	return rand.N(d) + 1 //nolint:gosec // jitter does not need a CSPRNG
}

func (e *Exporter) initializeProducer(ctx context.Context) error {
	e.initMu.Lock()
	defer e.initMu.Unlock()

	if e.initDone {
		return nil
	}

	if e.Settings == nil {
		e.Settings = NewSettings()
	}

	if e.AwsConfig == nil {
		cfg, err := loadDefaultConfig(ctx)
		if err != nil {
			return fmt.Errorf("impossible to init Kinesis exporter: %w", err)
		}

		e.AwsConfig = &cfg
	}

	if e.client == nil {
		e.client = kinesis.NewFromConfig(*e.AwsConfig, e.KinesisOptions...)
	}

	e.initDone = true

	return nil
}

// sendChunk sends one PutRecords call and retries only the records Kinesis rejected.
//
// PutRecords is not atomic: a response can accept some records and reject others
// (e.g. ProvisionedThroughputExceededException, InternalFailure). Records that
// were accepted are never resent within this call, so no duplicates are produced
// while retries succeed.
//
// Trade-off: Export(ctx, logger, events) error cannot report partial success. If
// records are still failing once the attempts are exhausted we return an error,
// and the caller (event store, ProcessPendingEvents) then keeps the whole batch
// and will resend it on the next flush, duplicating the records that were
// accepted here. We prefer that at-least-once behaviour over silently losing the
// rejected events; duplicates are limited to the retries-exhausted case.
func (e *Exporter) sendChunk(
	ctx context.Context,
	input *kinesis.PutRecordsInput,
) error {
	logger := logctx.From(ctx)
	pending := input.Records
	total := len(pending)

	for attempt := 1; ; attempt++ {
		req := *input
		req.Records = pending

		output, err := e.client.PutRecords(ctx, &req)
		if err != nil {
			return fmt.Errorf("send: put kinesis records: %w", err)
		}

		retry, failures := rejectedRecords(pending, output)
		if len(retry) == 0 {
			return nil
		}

		logger.WarnContext(ctx, "send: some records were rejected by Kinesis",
			slog.Int("failed", len(retry)), slog.Int("total", total), slog.Int("attempt", attempt))

		if attempt >= maxAttempts {
			return fmt.Errorf("%w: %d of %d records failed after %d attempts (error codes: %s)", errSend,
				len(retry), total, attempt, distinctCodes(failures))
		}

		pending = retry

		waitErr := e.wait(ctx, e.backoff(attempt))
		if waitErr != nil {
			return fmt.Errorf("send: %d of %d records failed, retry interrupted: %w",
				len(retry), total, waitErr)
		}
	}
}

// wait blocks for d or until ctx is done.
func (*Exporter) wait(ctx context.Context, d time.Duration) error {
	if ctxwait.Sleep(ctx, d) != nil {
		return fmt.Errorf("waiting to retry the Kinesis export: %w", ctx.Err())
	}

	return nil
}

// formatMessage returns the event encoded in the selected format. Will always use JSON for now.
func (*Exporter) formatMessage(event exporter.ExportableEvent) ([]byte, error) {
	b, err := jsonv2.Marshal(event, jsonkit.Wire())
	if err != nil {
		return nil, fmt.Errorf("marshal kinesis event: %w", err)
	}

	return b, nil
}

// defaultConfig loads the configuration of the default AWS chain; it is only reached by an exporter that is used as
// a library and has no AwsConfig.
func loadDefaultConfig(ctx context.Context) (aws.Config, error) {
	cfg, err := config.LoadDefaultConfig(ctx)
	if err != nil {
		return aws.Config{}, fmt.Errorf("load the default AWS configuration: %w", err)
	}

	return cfg, nil
}
