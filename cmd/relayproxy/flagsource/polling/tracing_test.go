package polling_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// tracedStore is a store whose requests are client spans of the context they get: what an instrumented client does.
type tracedStore struct {
	*memStore

	tracer trace.Tracer
}

func (s *tracedStore) Get(ctx context.Context, req objectstore.GetRequest) (objectstore.Object, error) {
	_, span := s.tracer.Start(ctx, "store.get", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()

	return s.memStore.Get(ctx, req)
}

func (s *tracedStore) List(ctx context.Context, req objectstore.ListRequest) (objectstore.ListPage, error) {
	_, span := s.tracer.Start(ctx, "store.list", trace.WithSpanKind(trace.SpanKindClient))
	defer span.End()

	return s.memStore.List(ctx, req)
}

func spanAttributes(span sdktrace.ReadOnlySpan) map[string]string {
	out := map[string]string{}

	for _, kv := range span.Attributes() {
		out[string(kv.Key)] = kv.Value.String()
	}

	return out
}

func TestSource_Poll_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		wantResult string
		wantStatus codes.Code
		failList   bool
		failGet    bool
		wantErr    bool
	}{
		{name: "a pass that worked", wantResult: "ok", wantStatus: codes.Unset},
		{
			name: "a pass that cannot list fails", failList: true, wantResult: "failed",
			wantStatus: codes.Error, wantErr: true,
		},
		{
			name: "a pass that cannot read is incomplete", failGet: true, wantResult: "incomplete",
			wantStatus: codes.Error, wantErr: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			mem := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
			mem.failList, mem.failGet, mem.failErr = tt.failList, tt.failGet, errDown

			store := &tracedStore{memStore: mem, tracer: provider.Tracer("test")}

			src, err := polling.New(&polling.Config{
				Backends:    map[string]polling.Backend{connSrc: {Store: store, Lister: store}},
				Sources:     []polling.SourceSpec{sourceSpec()},
				Concurrency: 2,
				Tracing:     tracing.New(provider, nil, nil),
			})
			require.NoError(t, err)

			_, err = pass(t, src)
			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			ended := sink.Ended()

			var parent sdktrace.ReadOnlySpan

			for _, span := range ended {
				if span.Name() == "flagsource.pass" {
					parent = span
				}
			}

			require.NotNil(t, parent, "a pass has a span")
			assert.Equal(t, trace.SpanKindInternal, parent.SpanKind())
			assert.False(t, parent.Parent().IsValid(), "the pass is the root of its trace")
			assert.Equal(t, tt.wantStatus, parent.Status().Code)

			attrs := spanAttributes(parent)
			assert.Equal(t, tt.wantResult, attrs["semaphore.flagsource.result"])
			assert.Equal(t, `["src"]`, attrs["semaphore.flagsource.connections"])
			assert.Equal(t, `["`+setsPrefix+`"]`, attrs["semaphore.flagsource.prefixes"])

			if tt.wantResult != "failed" {
				assert.Equal(t, "1", attrs["semaphore.flagsource.listed"])
			}

			requests := 0

			for _, span := range ended {
				if span.Name() == "store.list" || span.Name() == "store.get" {
					requests++

					assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID(), "no orphan request")
					assert.Equal(t, parent.SpanContext().TraceID(), span.SpanContext().TraceID())
				}
			}

			assert.Positive(t, requests)
		})
	}
}

// A source without providers builds no span object: nothing is recorded, and the answers are the same.
func TestSource_Poll_TracingOff(t *testing.T) {
	t.Parallel()

	store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
	src := newSource(t, store, func(cfg *polling.Config) { cfg.Tracing = tracing.Providers{} })

	events, err := pass(t, src)
	require.NoError(t, err)
	assert.Len(t, events, 2)
}
