package azurestore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// headerSink records the trace context headers of the requests a server received.
type headerSink struct {
	traceparent []string
	mu          sync.Mutex
}

func (h *headerSink) record(r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()

	h.traceparent = append(h.traceparent, r.Header.Get("Traceparent"))
}

func (h *headerSink) all() []string {
	h.mu.Lock()
	defer h.mu.Unlock()

	return append([]string(nil), h.traceparent...)
}

// A read through the store has a client span, a child of the span of the context, and carries the trace context.
func TestAzureStore_Tracing(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		status     int
		wantStatus codes.Code
		traced     bool
		wantErr    bool
	}{
		{name: "ok", status: http.StatusOK, traced: true, wantStatus: codes.Unset},
		{name: "a refused read", status: http.StatusForbidden, traced: true, wantStatus: codes.Error, wantErr: true},
		{name: "tracing off", status: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			headers := &headerSink{}
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				headers.record(r)
				w.Header().Set("ETag", tagOne)
				w.WriteHeader(tt.status)
				_, _ = w.Write([]byte(bodyABC))
			}))
			t.Cleanup(srv.Close)

			var providers tracing.Providers
			if tt.traced {
				providers = tracing.New(provider, nil, nil)
			}

			store, err := azurestore.New(&azurestore.Config{
				AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
				AccountKey: storekit.NewSecret(azKey()), Tracing: providers,
			})
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			ctx, parent := tracing.New(provider, nil, nil).Start(t.Context(), "test", "parent", trace.SpanKindInternal)
			_, err = store.Get(ctx, objectstore.GetRequest{Key: keyYAML, Limit: 100})

			parent.End()

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			if !tt.traced {
				assert.Len(t, sink.Ended(), 1, "only the parent: the store makes no span")
				assert.Equal(t, []string{""}, headers.all(), "no trace context on the request")

				return
			}

			var client sdktrace.ReadOnlySpan

			for _, span := range sink.Ended() {
				if span.SpanKind() == trace.SpanKindClient {
					client = span
				}
			}

			require.NotNil(t, client, "the request has a client span")
			assert.Equal(t, parent.SpanContext().SpanID(), client.Parent().SpanID())
			assert.Equal(t, tt.wantStatus, client.Status().Code)

			for _, span := range sink.Ended() {
				for _, kv := range span.Attributes() {
					assert.NotContains(t, kv.Value.String(), azKey(), "the key of the account is in no attribute")
				}
			}

			sent := headers.all()
			require.Len(t, sent, 1)
			assert.Contains(t, sent[0], client.SpanContext().TraceID().String(), "the trace context is on the request")
		})
	}
}
