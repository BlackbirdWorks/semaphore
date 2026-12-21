package polling_test

import (
	"bytes"
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// resultFailed is the result attribute of a pass that failed.
const resultFailed = "failed"

// spanPoll is the name of the root span of a poll.
const spanPoll = "flagsource poll"

// tracedSource is a source over a store whose requests are client spans, and the recorder of the spans.
func tracedSource(t *testing.T) (*polling.Source, tracing.Providers, *tracetest.SpanRecorder) {
	t.Helper()

	return tracedSourceWith(t, nil, nil)
}

// tracedSourceWith is [tracedSource] with a tune of the store and of the configuration.
func tracedSourceWith(
	t *testing.T, tuneStore func(*tracedStore), tuneConfig func(*polling.Config),
) (*polling.Source, tracing.Providers, *tracetest.SpanRecorder) {
	t.Helper()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	mem := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	store := &tracedStore{memStore: mem, tracer: provider.Tracer("test")}

	if tuneStore != nil {
		tuneStore(store)
	}

	providers := tracing.New(provider, nil, nil)

	cfg := &polling.Config{
		Backends:    map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
		Sources:     []polling.SourceSpec{sourceSpec()},
		Concurrency: 2,
		Tracing:     providers,
	}
	if tuneConfig != nil {
		tuneConfig(cfg)
	}

	src, err := polling.New(cfg)
	require.NoError(t, err)

	return src, providers, sink
}

// polls are the ended spans of the polls.
func polls(sink *tracetest.SpanRecorder) []sdktrace.ReadOnlySpan {
	var out []sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.Name() == spanPoll {
			out = append(out, span)
		}
	}

	return out
}

// A poll that runs in the context of a request is not a child of it: it is a root of a trace of its own, marked as
// background work, and the requests it makes are its children. The request has no background child.
func TestSource_Poll_TracingApartFromRequests(t *testing.T) {
	t.Parallel()

	src, providers, sink := tracedSource(t)

	ctx, request := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
	out := make(chan flagsource.Event, 64)

	require.NoError(t, src.Poll(ctx, out))
	request.End()

	got := polls(sink)
	require.Len(t, got, 1)

	poll := got[0]
	assert.False(t, poll.Parent().IsValid(), "a poll is a root")
	assert.NotEqual(t, request.SpanContext().TraceID(), poll.SpanContext().TraceID())
	assert.Equal(t, trace.SpanKindInternal, poll.SpanKind())
	assert.Empty(t, poll.Links(), "a poll that no request asked for links to nothing")

	attrs := spanAttributes(poll)
	assert.Equal(t, tracing.WorkBackground, attrs[tracing.AttrWork])
	assert.Equal(t, tracing.ComponentFlagSource, attrs[tracing.AttrComponent])

	requests := 0

	for _, span := range sink.Ended() {
		switch {
		case span.Name() == "store.get" || span.Name() == "store.list":
			requests++

			assert.Equal(t, poll.SpanContext().SpanID(), span.Parent().SpanID(), "no orphan request")
		case span.Name() != spanPoll:
			assert.NotEqual(
				t,
				request.SpanContext().SpanID(),
				span.Parent().SpanID(),
				"the request has no child: %s",
				span.Name(),
			)
		}

		texts := []string{span.Name(), span.Status().Description}

		for _, kv := range span.Attributes() {
			texts = append(texts, string(kv.Key), kv.Value.String())
		}

		text := strings.Join(texts, " ")

		assert.NotContains(t, text, flagFile(1), "no flag content in a span")
	}

	assert.Positive(t, requests)
}

// A refresh that a request makes wakes the loop: the pass that answers it links to the span of the request and has no
// parent.
func TestSource_Refresh_TracingLinksTheRequest(t *testing.T) {
	t.Parallel()

	src, providers, sink := tracedSource(t)

	runCtx, stop := context.WithCancel(t.Context())
	out := make(chan flagsource.Event, 1024)
	done := make(chan error, 1)

	go func() { done <- src.Run(runCtx, out) }()

	require.NoError(t, src.Refresh(t.Context()))

	ctx, request := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))

	require.NoError(t, src.Refresh(ctx))
	request.End()
	stop()
	require.NoError(t, <-done)

	linked := 0

	for _, poll := range polls(sink) {
		assert.False(t, poll.Parent().IsValid(), "a poll is never the child of a request")

		for _, link := range poll.Links() {
			if link.SpanContext.SpanID() == request.SpanContext().SpanID() {
				linked++
			}
		}
	}

	assert.Equal(t, 1, linked, "one poll answers the request and links to it")
}

// The log line of a failed pass has the component of the source and the IDs of the span of the pass, once each.
func TestSource_Poll_TracingLogLine(t *testing.T) {
	t.Parallel()

	var logged bytes.Buffer

	service, err := slogkit.New("json", "debug", slogkit.WithWriter(&logged))
	require.NoError(t, err)

	src, providers, sink := tracedSourceWith(t,
		func(store *tracedStore) { store.failList, store.failErr = true, errDown },
		func(cfg *polling.Config) { cfg.Logger = service.Slog })

	ctx, request := providers.Tracer().Start(t.Context(), "request", trace.WithSpanKind(trace.SpanKindServer))
	require.Error(t, src.Poll(ctx, make(chan flagsource.Event, 8)))
	request.End()

	got := polls(sink)
	require.Len(t, got, 1)

	line := logged.String()
	assert.Contains(t, line, `"component":"flagsource"`)
	assert.Contains(t, line, `"trace_id":"`+got[0].SpanContext().TraceID().String()+`"`)
	assert.Contains(t, line, `"span_id":"`+got[0].SpanContext().SpanID().String()+`"`)
	assert.Equal(t, 1, strings.Count(line, `"trace_id"`), line)
	assert.NotContains(t, line, request.SpanContext().TraceID().String(), "the line is not the request's")
}

// A pass cut because the relay stops is not an error; a pass that fails is; a place with a query string in its key
// is recorded without it.
func TestSource_Poll_TracingStatus(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantResult string
		wantStatus codes.Code
		cancel     bool
	}{
		{name: "a failed pass", wantStatus: codes.Error, wantResult: resultFailed},
		{name: "a cancelled pass", cancel: true, wantStatus: codes.Unset, wantResult: "cancelled"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			src, _, sink := tracedSourceWith(t, func(store *tracedStore) {
				store.failList, store.failErr = true, errDown

				if tt.cancel {
					// the relay stops while the pass lists
					store.failErr = context.Canceled
					store.onList = cancel
				}
			}, nil)

			require.Error(t, src.Poll(ctx, make(chan flagsource.Event, 8)))

			got := polls(sink)
			require.Len(t, got, 1)
			assert.Equal(t, tt.wantStatus, got[0].Status().Code)
			assert.Equal(t, tt.wantResult, spanAttributes(got[0])["semaphore.flagsource.result"])
		})
	}
}

func TestSource_Poll_TracingPlaceHasNoQuery(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("U0VDUkVUU0lH")

	src, _, sink := tracedSourceWith(t, nil, func(cfg *polling.Config) {
		cfg.Sources = []polling.SourceSpec{{Connection: connSrc, Prefix: "sets?X-Signature=" + secret + "#frag/"}}
	})

	//nolint:errcheck // test checks concurrency or faults; return error not under test
	_ = src.Poll(t.Context(), make(chan flagsource.Event, 8))

	got := polls(sink)
	require.Len(t, got, 1)
	assert.Equal(t, `["sets"]`, spanAttributes(got[0])["semaphore.flagsource.prefixes"])
}
