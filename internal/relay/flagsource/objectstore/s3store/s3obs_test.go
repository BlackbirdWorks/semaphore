package s3store_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"runtime/pprof"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	oteltrace "go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/connection"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/s3store"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	flagContent = "FLAG-CONTENT-must-not-leak"
	settleBound = 10 * time.Second
	settleTick  = 10 * time.Millisecond
	leakLabel   = "s3store-leak-test"
)

// spanText is every string a span carries: its name, attribute values, status description and event attributes.
func spanText(span sdktrace.ReadOnlySpan) string {
	var out strings.Builder

	out.WriteString(span.Name() + " " + span.Status().Description)

	add := func(attrs []attribute.KeyValue) {
		for _, kv := range attrs {
			out.WriteString(" " + string(kv.Key) + "=" + kv.Value.String())
		}
	}

	add(span.Attributes())

	for _, event := range span.Events() {
		out.WriteString(" " + event.Name)
		add(event.Attributes)
	}

	return out.String()
}

// TestS3Store_Spans: every request of the store is one client span of the AWS SDK (S3.<Operation>) under the span of
// the caller, however many attempts it took, and the span of a failed request carries the error status.
func TestS3Store_Spans(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call     func(context.Context, *testing.T, *s3store.Store) error
		name     string
		wantSpan string
		steps    []httpStep
		wantErr  bool
	}{
		{
			name: "GetObject", wantSpan: spanGet, steps: []httpStep{okAnswer(flagContent)},
			call: func(ctx context.Context, _ *testing.T, s *s3store.Store) error {
				_, err := s.Get(ctx, objectstore.GetRequest{Key: "k", Limit: 100})
				if err != nil {
					return fmt.Errorf("get: %w", err)
				}

				return nil
			},
		},
		{
			name: "GetObject retried once is still one span", wantSpan: spanGet,
			steps: []httpStep{{status: 500, body: internalXML}, okAnswer(flagContent)},
			call: func(ctx context.Context, _ *testing.T, s *s3store.Store) error {
				_, err := s.Get(ctx, objectstore.GetRequest{Key: "k", Limit: 100})
				if err != nil {
					return fmt.Errorf("get: %w", err)
				}

				return nil
			},
		},
		{
			name: "ListObjectsV2", wantSpan: "S3.ListObjectsV2",
			steps: []httpStep{{status: 200, body: xmlHead + `<ListBucketResult></ListBucketResult>`}},
			call: func(ctx context.Context, _ *testing.T, s *s3store.Store) error {
				_, err := s.List(ctx, objectstore.ListRequest{})
				if err != nil {
					return fmt.Errorf("list: %w", err)
				}

				return nil
			},
		},
		{
			name: "HeadObject", wantSpan: "S3.HeadObject", steps: []httpStep{okAnswer("")},
			call: func(ctx context.Context, _ *testing.T, s *s3store.Store) error {
				_, err := s.Head(ctx, "k")
				if err != nil {
					return fmt.Errorf("head: %w", err)
				}

				return nil
			},
		},
		{
			name: "a denied request ends its span with an error", wantSpan: spanGet, wantErr: true,
			steps: []httpStep{{status: 403, body: deniedXML}},
			call: func(ctx context.Context, _ *testing.T, s *s3store.Store) error {
				_, err := s.Get(ctx, objectstore.GetRequest{Key: "k", Limit: 100})
				if err != nil {
					return fmt.Errorf("get: %w", err)
				}

				return nil
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			store := newObsStore(t, &scriptedTransport{steps: tt.steps},
				connection.WithTracing(tracing.New(provider, nil, nil)))

			ctx, parent := provider.Tracer("test").Start(t.Context(), "caller")
			err := tt.call(ctx, t, store)

			parent.End()

			if tt.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			var calls []sdktrace.ReadOnlySpan

			for _, span := range sink.Ended() {
				if span.SpanKind() == oteltrace.SpanKindClient && strings.HasPrefix(span.Name(), "S3.") {
					calls = append(calls, span)
				}
			}

			require.Len(t, calls, 1, "one client span for the request")
			assert.Equal(t, tt.wantSpan, calls[0].Name())
			assert.Equal(t, parent.SpanContext().SpanID(), calls[0].Parent().SpanID(), "a child of the caller")

			if tt.wantErr {
				assert.Equal(t, codes.Error, calls[0].Status().Code)
			} else {
				assert.NotEqual(t, codes.Error, calls[0].Status().Code)
			}
		})
	}
}

// TestS3Store_NoSecretsInErrorsLogsOrSpans: the credentials of the connection and the content of an object are in no
// error text, no log line and no span of any request, failed or not.
func TestS3Store_NoSecretsInErrorsLogsOrSpans(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	var logs bytes.Buffer

	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))

	steps := slices.Concat([]httpStep{
		okAnswer(flagContent),
		{status: 403, body: deniedXML},
		{status: 200, body: xmlHead + `<ListBucketResult><Contents><Key>sets/a</Key><ETag>"e"</ETag><Size>3</Size>` +
			`</Contents></ListBucketResult>`},
	}, attempts3(httpStep{status: 500, body: internalXML}))

	store := newObsStore(t, &scriptedTransport{steps: steps},
		connection.WithTracing(tracing.New(provider, nil, nil)), connection.WithLogger(logger))

	var texts []string

	collect := func(err error) {
		if err != nil {
			texts = append(texts, err.Error(), fmt.Sprintf("%+v", err))
		}
	}

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: "k", Limit: 100})
	require.NoError(t, err)
	assert.Equal(t, flagContent, string(obj.Bytes))

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: "k", Limit: 100})
	require.Error(t, err)
	collect(err)

	_, err = store.List(t.Context(), objectstore.ListRequest{})
	require.NoError(t, err)

	_, err = store.Head(t.Context(), "k")
	require.Error(t, err)
	collect(err)

	for _, span := range sink.Ended() {
		texts = append(texts, spanText(span))
	}

	texts = append(texts, logs.String())
	all := strings.Join(texts, "\n")

	for _, secret := range []string{"secret-test", "AKIDTEST", flagContent} {
		assert.NotContains(t, all, secret)
	}
}

// newObsStore is a store on a factory with the options, over the transport.
func newObsStore(t *testing.T, rt http.RoundTripper, opts ...connection.Option) *s3store.Store {
	t.Helper()

	return storeOn(t, rt, opts...)
}

// goroutinesLabelled counts the goroutines that carry the pprof label of the test. The label is inherited by every
// goroutine started from a labelled one, so the dial, read and write loops of the SDK client of the test are counted
// and the goroutines of the tests that run beside it are not.
func goroutinesLabelled(value string) int {
	var dump bytes.Buffer

	_ = pprof.Lookup("goroutine").WriteTo(&dump, 1)

	total := 0

	var count int

	for line := range strings.SplitSeq(dump.String(), "\n") {
		if n, _, found := strings.Cut(line, " @ "); found {
			count, _ = strconv.Atoi(n)

			continue
		}

		if strings.HasPrefix(line, "# labels:") && strings.Contains(line, `"`+leakLabel+`":"`+value+`"`) {
			total += count
		}
	}

	return total
}

// TestS3Store_NoGoroutineLeak: after the requests are done and the connection is removed from the factory, no goroutine
// of the store or of its SDK client is left, also for a request that was cancelled in flight. Before that the same
// count sees the idle connection, so the check can fail.
func TestS3Store_NoGoroutineLeak(t *testing.T) {
	t.Parallel()

	inFlight := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch {
		case strings.HasSuffix(r.URL.Path, "/hang"):
			close(inFlight)
			<-r.Context().Done()
		case r.URL.Query().Get("list-type") == "2":
			w.Header().Set("Content-Type", "application/xml")
			_, _ = w.Write([]byte(xmlHead + `<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`))
		default:
			_, _ = w.Write([]byte(helloBody))
		}
	}))
	t.Cleanup(srv.Close)

	spec := s3Spec()
	spec.Endpoint = srv.URL

	fac := connection.New()
	require.NoError(t, fac.Set(s3Conn, spec))

	store := s3store.New(fac, s3Conn, s3Bucket)
	label := t.Name()

	pprof.Do(t.Context(), pprof.Labels(leakLabel, label), func(ctx context.Context) {
		for range 5 {
			_, err := store.Get(ctx, objectstore.GetRequest{Key: "k", Limit: 100})
			require.NoError(t, err)

			_, err = store.List(ctx, objectstore.ListRequest{})
			require.NoError(t, err)
		}

		assert.Positive(
			t,
			goroutinesLabelled(label),
			"the keep-alive connection of the client is counted while it is open",
		)

		reqCtx, cancel := context.WithCancel(ctx)
		done := make(chan error, 1)

		go func() {
			_, err := store.Get(reqCtx, objectstore.GetRequest{Key: "hang", Limit: 100})
			done <- err
		}()

		<-inFlight
		cancel()
		assert.ErrorIs(t, <-done, context.Canceled)
	})

	fac.Remove(s3Conn)

	assert.Eventually(t, func() bool { return goroutinesLabelled(label) == 0 }, settleBound, settleTick,
		"goroutines of the store or its client left after the connection was removed")
}
