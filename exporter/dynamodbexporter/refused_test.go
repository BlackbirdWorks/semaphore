package dynamodbexporter_test

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// refuser is a client that answers the writes that hold a flag with an error while it is armed, and applies the others.
// With lasts set it answers the last-use write of the flag too.
type refuser struct {
	client dynamodbexporter.Client
	err    error
	flag   string
	mu     sync.Mutex
	lasts  bool
}

func (r *refuser) UpdateItem(
	ctx context.Context, req *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	r.mu.Lock()
	flag, err, lasts := r.flag, r.err, r.lasts
	r.mu.Unlock()

	pk := attr(req.Key["pk"])
	hit := err != nil && ((strings.HasPrefix(pk, "u3#") && holds(req, flag)) ||
		(lasts && strings.HasPrefix(pk, "u1#last#") && attr(req.Key["sk"]) == flag))

	if hit {
		return nil, err
	}

	out, got := r.client.UpdateItem(ctx, req, opts...)

	return out, wrapped(got)
}

func (r *refuser) arm(flag string, err error, lasts bool) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.flag, r.err, r.lasts = flag, err, lasts
}

// A part that the store refuses for good keeps what it stored before: the seal never replaces it with a smaller map
// (the stored 10 read as 0 before), and the counts after the drop go to a fresh part, so the reader's sum is what was
// stored plus those. A refusal that may pass (throttling, access denied, network) stays dirty and is written again.
func TestExporter_Export_RefusedPart(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err         error
		name        string
		wantRead    int64
		wantRefused int
	}{
		{name: "ValidationException drops the part", err: api("ValidationException"), wantRead: 12, wantRefused: 2},
		{
			name: "ItemCollectionSizeLimitExceededException drops the part",
			err:  api("ItemCollectionSizeLimitExceededException"), wantRead: 12, wantRefused: 2,
		},
		{name: "throttling is retried", err: api("ThrottlingException"), wantRead: 17},
		{name: "access denied is retried", err: api("AccessDeniedException"), wantRead: 17},
		{name: "a network error is retried", err: errRefused, wantRead: 17},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			w := newWorld()
			bad := &refuser{client: w.table.Region(eastRegion)}
			exp := w.writer(t, bad)

			export(t, exp, w.record("f1", 10))
			w.table.Advance(time.Second)

			bad.arm("f1", tt.err, false)
			export(t, exp, w.record("f1", 5))
			w.table.Advance(time.Second)

			bad.arm("", nil, false)
			export(t, exp, w.record("f1", 2))

			// the hour is over by more than the lateness: any flush makes the seal that is due
			w.table.Advance(2 * time.Hour)
			export(t, exp, w.record("other", 1))
			w.converge()

			w.both(t, "f1", tt.wantRead)
			assert.Equal(t, tt.wantRefused, exp.Stats().Refused)
		})
	}
}

// A flush in which every write is refused for good is no error once the batch is counted: the manager keeps the
// events of a failed Export and sends them again, and the ledger would count them twice.
func TestExporter_Export_AllRefusedIsNotAnError(t *testing.T) {
	t.Parallel()

	w := newWorld()
	bad := &refuser{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)

	bad.arm("f1", api("ValidationException"), true)

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{w.record("f1", 5)}))
	assert.Equal(t, 2, exp.Stats().Refused, "the hour and the day")
	assert.Zero(t, exp.Stats().Dirty)

	lines := logs.FilterMessageSnippet("drops counts")
	require.Equal(t, 1, lines.Len())
	assert.EqualValues(t, 3, lines.All()[0].ContextMap()["items"], "the hour, the day and the last use")
	assert.Equal(t, "ValidationException", lines.All()[0].ContextMap()["code"])

	// the next records count into a fresh part: the 5 were never stored and are not counted again
	bad.arm("", nil, false)
	w.table.Advance(time.Second)
	export(t, exp, w.record("f1", 3))
	w.converge()

	w.both(t, "f1", 3)
}

// A flush in which some items are refused for good and others are written: the others are stored, the refused one is
// logged once, the flag counts on in a new part.
func TestExporter_Export_MixedFlush(t *testing.T) {
	t.Parallel()

	require.NotEqual(t, dynamoschema.Shard("f1"), dynamoschema.Shard("f2"))

	w := newWorld()
	bad := &refuser{client: w.table.Region(eastRegion)}
	exp := w.writer(t, bad)
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)

	// the hour and the day of f1 are refused for good, those of f2 are written
	bad.arm("f1", api("ValidationException"), false)
	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{w.record("f1", 4), w.record("f2", 6)}))

	assert.Equal(t, 2, exp.Stats().Refused)
	assert.Equal(t, 1, logs.FilterMessageSnippet("drops counts").Len())

	bad.arm("", nil, false)
	w.table.Advance(time.Second)
	export(t, exp, w.record("f1", 1), w.record("f2", 1))
	w.converge()

	w.both(t, "f1", 1)
	w.both(t, "f2", 7)
	assert.Equal(t, 1, logs.FilterMessageSnippet("drops counts").Len(), "a dropped part is logged once")
}

// A late record of a closed bucket goes to ONE item for each (bucket, kind, shard) while that item is in memory: a
// stream of late batches rewrites it, with absolute totals, and a gap longer than the idle time makes a new one.
func TestExporter_Export_LateItemIsReused(t *testing.T) {
	t.Parallel()

	w := newWorld()
	exp := w.writer(t, w.table.Region(eastRegion))
	late := func(count int64) *exporter.UsageEvent { return usageEvent(globalSet, "f1", count, start()) }

	w.table.Advance(3 * time.Hour)

	for range 3 {
		export(t, exp, late(2))
		w.table.Advance(time.Second)
	}

	w.converge()
	assert.Len(t, w.packedItems(westRegion), 1, "three late batches, one item")
	w.both(t, "f1", 6)

	// idle for longer than an hour: another flush forgets the item, and the next late record makes a new one
	w.table.Advance(2 * time.Hour)
	export(t, exp, w.record("other", 1))
	export(t, exp, late(1))
	w.converge()

	assert.Len(t, w.packedItems(eastRegion), 3, "the two late items of f1, and the hour of the other flag")
	w.both(t, "f1", 7)
}

// blocker is a client that holds its calls (after the first one is made to fail) until release is called.
type blocker struct {
	client  dynamodbexporter.Client
	entered chan struct{}
	freed   chan struct{}
	once    sync.Once
	mu      sync.Mutex
	mode    blockMode
}

type blockMode int

const (
	blockNone blockMode = iota
	blockFail
	blockHold
)

func (b *blocker) UpdateItem(
	ctx context.Context, req *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	b.mu.Lock()
	mode := b.mode
	b.mu.Unlock()

	switch mode {
	case blockFail:
		return nil, errRefused
	case blockHold:
		select {
		case b.entered <- struct{}{}:
		default:
		}

		select {
		case <-b.freed:
		case <-ctx.Done():
			return nil, fmt.Errorf("held: %w", ctx.Err())
		}
	case blockNone:
	}

	out, err := b.client.UpdateItem(ctx, req, opts...)

	return out, wrapped(err)
}

func (b *blocker) release() { b.once.Do(func() { close(b.freed) }) }

func (b *blocker) set(mode blockMode) {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.mode = mode
}

// A background pass holds the write phase. An Export with a context that is over returns at once with nil: its batch is
// counted, and goes out with the next pass (not lost, not counted twice).
func TestExporter_Export_ContextEndsWhileAPassWrites(t *testing.T) {
	t.Parallel()

	w := newWorld()
	hold := &blocker{
		client: w.table.Region(eastRegion), entered: make(chan struct{}, 1), freed: make(chan struct{}),
	}
	ticks := make(chan time.Time)
	exp := w.writer(t, hold)
	exp.Ticks = ticks

	t.Cleanup(hold.release)

	hold.set(blockFail)
	export(t, exp, w.record("f1", 5))
	assert.Equal(t, 2, exp.Stats().Dirty)

	// the pass of the tick takes the write phase and holds in the store
	hold.set(blockHold)

	ticks <- w.table.Now()

	<-hold.entered

	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.NoError(t, exp.Export(ctx, []exporter.ExportableEvent{w.record("f1", 2)}))
	assert.Equal(t, 2, exp.Stats().Dirty, "counted, and not written yet")

	hold.release()

	// the second tick is taken after the first pass ended (it wrote the 5), and the third after the pass of the second
	// ended: it wrote the 7
	ticks <- w.table.Now()

	ticks <- w.table.Now()

	assert.Zero(t, exp.Stats().Dirty)

	w.converge()
	w.both(t, "f1", 7)
}

// The last flush of Close runs under a root span of its own, as the pass of the background retry does, and the client
// call is its child.
func TestExporter_Close_RootSpan(t *testing.T) {
	t.Parallel()

	recorder := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	spans := &spanClient{}
	exp := newExporter(t, spans)
	exp.Tracing = tracing.Providers{TracerProvider: provider}

	// a failed write leaves the counts dirty for Close
	spans.setFail(true)

	require.NoError(t, exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent("a", "f1", 1, now())}))

	spans.setFail(false)

	require.NoError(t, exp.Close())

	ended := recorder.Ended()
	require.Len(t, ended, 1)
	assert.Equal(t, tracing.ComponentExporter+" close", ended[0].Name())
	assert.False(t, ended[0].Parent().IsValid(), "a root span")
	assert.Equal(t, ended[0].SpanContext().TraceID(), spans.trace)
}

// spanClient applies nothing: it fails or answers, and keeps the trace of the last call that succeeded.
type spanClient struct {
	trace trace.TraceID
	mu    sync.Mutex
	fail  bool
}

func (s *spanClient) UpdateItem(
	ctx context.Context, _ *dynamodb.UpdateItemInput, _ ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.fail {
		return nil, errRefused
	}

	s.trace = trace.SpanContextFromContext(ctx).TraceID()

	return &dynamodb.UpdateItemOutput{}, nil
}

func (s *spanClient) setFail(fail bool) {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.fail = fail
}
