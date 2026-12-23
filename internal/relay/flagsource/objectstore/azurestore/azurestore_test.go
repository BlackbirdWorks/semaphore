package azurestore_test

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/cloudfake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

const (
	hdrRetryAfter = "Retry-After"
	hdrGeneration = "X-Goog-Generation"
	tagOne        = `"0x1"`
	jsonNoBucket  = `{"error":{"code":404,"message":"The specified bucket does not exist."}}`
	xmlCode       = "x-ms-error-code"
)

const (
	msgNoBucket   = "the bucket or container is required"
	msgBadPrefix  = "the prefix is not a clean relative path"
	msgBadTimeout = "the request timeout is out of bounds"
)

// closeFailureBound is how long a failing run waits for a connection that Close left open; a passing run does not wait.
const closeFailureBound = 30 * time.Second

// headerSink records the trace context headers of the requests a server received.
type headerSink struct {
	traceparent []string
	mu          sync.Mutex
}

func azStoreOn(t *testing.T, handler http.Handler) *azurestore.Store {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	store, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
		AccountKey: storekit.NewSecret(azKey()),
	})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	return store
}

func TestAzureBlobStore_Get(t *testing.T) {
	t.Parallel()

	tag := map[string]string{"ETag": tagOne}
	cond := objectstore.GetRequest{Key: keyYAML, ETag: tagOne, Limit: 100}
	plain := objectstore.GetRequest{Key: keyYAML, Limit: 100}
	code := func(name string) map[string]string { return map[string]string{xmlCode: name} }

	tests := []struct {
		name string
		resp storetest.Answer
		req  objectstore.GetRequest
		want storetest.WantGet
	}{
		{
			name: "ok",
			resp: storetest.Answer{Status: 200, Body: bodyABC, Headers: tag},
			req:  plain,
			want: storetest.WantGet{ETag: tagOne, Marker: "0x1", Body: bodyABC},
		},
		{
			name: "304 for a condition",
			resp: storetest.Answer{Status: 304},
			req:  cond,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotModified},
		},
		{
			name: "304 without a condition",
			resp: storetest.Answer{Status: 304},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError},
		},
		{
			name: "200 with the held ETag",
			resp: storetest.Answer{Status: 200, Body: bodyABC, Headers: tag},
			req:  cond,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotModified},
		},
		{
			name: "200 without an ETag", resp: storetest.Answer{Status: 200, Body: bodyABC}, req: plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "blob not found",
			resp: storetest.Answer{Status: 404, Headers: code("BlobNotFound")},
			req:  plain,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotFound},
		},
		{
			name: "container not found",
			resp: storetest.Answer{Status: 404, Headers: code("ContainerNotFound")},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "403",
			resp: storetest.Answer{Status: 403, Headers: code("AuthorizationFailure")},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "401",
			resp: storetest.Answer{Status: 401, Headers: code("AuthenticationFailed")},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "429 with a wait",
			resp: storetest.Answer{Status: 429, Headers: map[string]string{hdrRetryAfter: "12"}},
			req:  plain,
			want: storetest.WantGet{
				Reason:     objectstore.ReasonError,
				Retryable:  true,
				Throttled:  true,
				RetryAfter: 12 * time.Second,
			},
		},
		{
			name: "503 ServerBusy",
			resp: storetest.Answer{Status: 503, Headers: map[string]string{xmlCode: "ServerBusy", hdrRetryAfter: "30"}},
			req:  plain,
			want: storetest.WantGet{
				Reason:     objectstore.ReasonError,
				Retryable:  true,
				Throttled:  true,
				RetryAfter: 30 * time.Second,
			},
		},
		{
			name: "503 without a code",
			resp: storetest.Answer{Status: 503},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "500",
			resp: storetest.Answer{Status: 500},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "body over the limit",
			resp: storetest.Answer{Status: 200, Body: strings.Repeat("x", 11), Headers: tag},
			req: objectstore.GetRequest{
				Key:   keyYAML,
				Limit: 10,
			},
			want: storetest.WantGet{Sentinel: objectstore.ErrTooLarge},
		},
		{
			name: "an unknown version",
			resp: storetest.Answer{Status: 400, Headers: code("InvalidQueryParameterValue")},
			req: objectstore.GetRequest{
				Key:       keyYAML,
				VersionID: "nope",
				Limit:     10,
			},
			want: storetest.WantGet{Sentinel: objectstore.ErrNotFound},
		},
		{
			name: "a 400 without a version",
			resp: storetest.Answer{Status: 400},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "an unclean key",
			resp: storetest.Answer{Status: 200, Headers: tag},
			req: objectstore.GetRequest{
				Key:   keyUnclean,
				Limit: 10,
			},
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj, err := azStoreOn(t, tt.resp).Get(t.Context(), tt.req)
			storetest.AssertGet(t, &tt.want, &obj, err)
		})
	}
}

// TestAzureBlobStore_GetModified: the time of the last change of the blob is the time of the object.
func TestAzureBlobStore_GetModified(t *testing.T) {
	t.Parallel()

	const lastModified = "Sat, 15 Mar 2025 10:30:00 GMT"

	handler := storetest.Answer{
		Status: http.StatusOK, Body: bodyABC, Headers: map[string]string{"ETag": tagOne, "Last-Modified": lastModified},
	}

	obj, err := azStoreOn(t, handler).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 100})
	require.NoError(t, err)

	assert.Equal(t, time.Date(2025, time.March, 15, 10, 30, 0, 0, time.UTC), obj.Modified.UTC())
}

// TestAzureBlobStore_NoAnswer: a connection that is cut before any answer is a failure that may pass, and the cause
// names no address.
func TestAzureBlobStore_NoAnswer(t *testing.T) {
	t.Parallel()

	cut := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			return
		}

		conn, _, err := hijacker.Hijack()
		if err == nil {
			//nolint:errcheck // best-effort cleanup in test teardown
			_ = conn.Close()
		}
	})

	obj, err := azStoreOn(t, cut).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})

	storetest.AssertGet(t, &storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true}, &obj, err)
	assert.NotContains(t, err.Error(), "127.0.0.1")
}

func TestNewAzureBlobStore(t *testing.T) {
	t.Parallel()

	good := azurestore.Config{
		AccountName: "a",
		Container:   "c",
		Endpoint:    "http://127.0.0.1:1/a",
		AccountKey:  storekit.NewSecret(azKey()),
	}

	tests := []struct {
		change func(*azurestore.Config)
		name   string
		want   string
	}{
		{name: "minimal", change: func(*azurestore.Config) {}},
		{
			name:   "reserved container $root",
			change: func(c *azurestore.Config) { c.Container = "$root" },
		},
		{
			name:   "no account",
			change: func(c *azurestore.Config) { c.AccountName = "" },
			want:   "the account name is required",
		},
		{
			name:   "no container",
			change: func(c *azurestore.Config) { c.Container = "" },
			want:   msgNoBucket,
		},
		{
			name:   "invalid account name",
			change: func(c *azurestore.Config) { c.AccountName = "acct.evil" },
			want:   "the account name is not valid",
		},
		{
			name:   "invalid container",
			change: func(c *azurestore.Config) { c.Container = "c/../other" },
			want:   "the container is not valid",
		},
		{
			name:   "bad prefix",
			change: func(c *azurestore.Config) { c.Prefix = "../x" },
			want:   msgBadPrefix,
		},
		{
			name:   "cleartext endpoint",
			change: func(c *azurestore.Config) { c.Endpoint = "http://blob.example.com" },
			want:   "cleartext http is allowed for a loopback host only",
		},
		{
			name: "timeout over the bound",
			change: func(c *azurestore.Config) {
				c.RequestTimeout = storekit.MaxCloudRequestTimeout + time.Second
			},
			want: msgBadTimeout,
		},
		{
			name: "an account key that is no base64",
			change: func(c *azurestore.Config) {
				c.AccountKey = storekit.NewSecret(cloudSecret() + "!")
			},
			want: "the account key is not valid",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := good
			tt.change(&cfg)

			store, err := azurestore.New(&cfg)
			if tt.want == "" {
				require.NoError(t, err)
				store.CloseIdleConnections()

				return
			}

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.Contains(t, err.Error(), tt.want)
			assert.NotContains(t, err.Error(), cloudSecret())
		})
	}
}

// TestNewAzureBlobStore_AccountKey: a key that is not valid is refused at start, and the refusal quotes nothing of it.
func TestNewAzureBlobStore_AccountKey(t *testing.T) {
	t.Parallel()

	_, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, AccountKey: storekit.NewSecret("not base64: " + cloudSecret()),
	})

	require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
	require.ErrorContains(t, err, "the account key is not valid")
	assert.NotContains(t, err.Error(), cloudSecret())
}

// TestNewAzureBlobStore_AmbientCredentials: with no key the store is built on the ambient credentials of the
// environment (which are asked for at the first request, not at start).
func TestNewAzureBlobStore_AmbientCredentials(t *testing.T) {
	t.Parallel()

	store, err := azurestore.New(&azurestore.Config{AccountName: azAccount, Container: azContainer})
	require.NoError(t, err)

	store.CloseIdleConnections()
}

// TestAzureBlobStore_Format: every verb prints the container and nothing of the setting.
func TestAzureBlobStore_Format(t *testing.T) {
	t.Parallel()

	store, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, Prefix: "tenant", AccountKey: storekit.NewSecret(azKey()),
	})
	require.NoError(t, err)

	t.Cleanup(store.CloseIdleConnections)

	for _, verb := range []string{"%v", "%+v", "%#v", "%s"} {
		got := fmt.Sprintf(verb, store)

		assert.Equal(t, "AzureBlobStore{"+azContainer+"}", got, verb)
		assert.NotContains(t, got, azKey(), verb)
	}
}

func TestConformance_AzureStore(t *testing.T) {
	t.Parallel()

	for _, prefix := range []string{"", "tenant/a"} {
		name := nameAzure
		if prefix != "" {
			name = "azure-prefix"
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			report := storetest.Run(t, name, storetest.CloudWaivers(), azFixtureOf(prefix))

			assert.Equal(
				t,
				map[string]string{
					storetest.CaseContentAddressedETag: "content-addressed-etag: " + storetest.ReasonCloudETag,
				},
				report.Unsupported,
			)
			assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
		})
	}
}

// connectionServer starts a server whose closed connections are announced on the returned channel.
func connectionServer(t *testing.T, handler http.Handler) (*httptest.Server, <-chan struct{}) {
	t.Helper()

	closed := make(chan struct{}, 8)

	srv := httptest.NewUnstartedServer(handler)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			closed <- struct{}{}
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	return srv, closed
}

// requireStillOpen fails when the server already saw a connection close.
func requireStillOpen(t *testing.T, closed <-chan struct{}) {
	t.Helper()

	select {
	case <-closed:
		require.FailNow(t, "the connection was closed before the store was asked to release it")
	default:
	}
}

// requireClosed waits for the server to see a connection close. The timer is only the bound of a failure: a store
// that does not release its pool would otherwise block here until the package timeout.
func requireClosed(t *testing.T, closed <-chan struct{}) {
	t.Helper()

	select {
	case <-closed:
	case <-time.After(closeFailureBound):
		require.FailNow(t, "the idle connection stayed open")
	}
}

// TestAzureBlobStore_CloseIdleConnections: the same for the Azure store, over the emulation of the blob service. (The
// Close of the Google Cloud Storage store has its own: TestGCSStore_CloseClosesTheConnections.)
func TestAzureBlobStore_CloseIdleConnections(t *testing.T) {
	t.Parallel()

	backend := cloudfake.NewAzure("")
	srv, closed := connectionServer(t, backend)

	store, err := azurestore.New(&azurestore.Config{
		AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
		AccountKey: storekit.NewSecret(azKey()),
	})
	require.NoError(t, err)

	require.NoError(t, backend.Put(keyYAML, []byte(bodyABC)))

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)
	assert.Equal(t, bodyABC, string(obj.Bytes))

	requireStillOpen(t, closed)

	store.CloseIdleConnections()

	requireClosed(t, closed)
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

// clientSpans are the ended spans of the client kind.
func clientSpans(sink *tracetest.SpanRecorder) []sdktrace.ReadOnlySpan {
	var clients []sdktrace.ReadOnlySpan

	for _, span := range sink.Ended() {
		if span.SpanKind() == trace.SpanKindClient {
			clients = append(clients, span)
		}
	}

	return clients
}

// assertNoAttributeHolds checks that no attribute of any ended span contains the secret.
func assertNoAttributeHolds(t *testing.T, sink *tracetest.SpanRecorder, secret, msg string) {
	t.Helper()

	for _, span := range sink.Ended() {
		for _, kv := range span.Attributes() {
			assert.NotContains(t, kv.Value.String(), secret, msg)
		}
	}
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
				//nolint:errcheck // best-effort write in test handler or fake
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

			ctx, parent := tracing.New(provider, nil, nil).
				Tracer().
				Start(t.Context(), "parent", trace.WithSpanKind(trace.SpanKindInternal))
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

			clients := clientSpans(sink)

			require.NotEmpty(t, clients, "the request has a client span")

			client := clients[len(clients)-1]
			assert.Equal(t, parent.SpanContext().SpanID(), client.Parent().SpanID())
			assert.Equal(t, tt.wantStatus, client.Status().Code)

			assertNoAttributeHolds(t, sink, azKey(), "the key of the account is in no attribute")

			sent := headers.all()
			require.Len(t, sent, 1)
			assert.Contains(t, sent[0], client.SpanContext().TraceID().String(), "the trace context is on the request")
		})
	}
}

// TestAzureBlobStore_ParallelGets: the answer a call reads is the answer of its own request.
func TestAzureBlobStore_ParallelGets(t *testing.T) {
	t.Parallel()

	store := azStoreOn(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "busy") {
			w.Header().Set("X-Ms-Error-Code", "ServerBusy")
			w.Header().Set(hdrRetryAfter, "7")
			w.WriteHeader(http.StatusServiceUnavailable)

			return
		}

		w.Header().Set("ETag", tagOne)
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("ok"))
	}))

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		fail []string
	)

	for i := range 64 {
		wg.Go(func() {
			key := "good"
			if i%2 == 0 {
				key = "busy"
			}

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: key, Limit: 10})
			fetchErr, isFetch := errors.AsType[*objectstore.FetchError](err)

			good := key == "good" && err == nil && string(obj.Bytes) == "ok"
			busy := key == "busy" && isFetch && fetchErr.Throttled && fetchErr.RetryAfter == 7*time.Second

			if !good && !busy {
				mu.Lock()

				fail = append(fail, fmt.Sprintf("%s: %v", key, err))
				mu.Unlock()
			}
		})
	}

	wg.Wait()

	assert.Empty(t, fail)
}

func cloudSecret() string {
	return testsecret.Decode("UzNDUjNULVZBTFVFLTAxMjM0NTY3ODk=")
}

// A RoundTripper in the config routes Azure Blob requests through memory instead of a real socket, keeps the tracing
// wrapper around it, and a nil transport leaves the store using its own.
func TestNew_RoundTripper(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	backend := cloudfake.NewAzure("")
	require.NoError(t, backend.Put(keyYAML, []byte("from azure memory")))

	network := memhttp.New()
	network.Handle("azure.test", backend)

	store, err := azurestore.New(&azurestore.Config{
		AccountName:  cloudfake.AzureAccount,
		Container:    cloudfake.AzureContainer,
		Endpoint:     backend.Endpoint("https://azure.test"),
		AccountKey:   storekit.NewSecret(cloudfake.AzureKey()),
		Tracing:      tracing.New(provider, nil, nil),
		RoundTripper: network,
	})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "from azure memory", string(got.Bytes))

	require.Len(t, network.Requests(), 1)
	assert.NotEmpty(t, network.Requests()[0].Header.Get("Traceparent"), "the request carries the trace context")
	assert.NotEmpty(t, sink.Ended(), "a client span was recorded")

	plain, err := azurestore.New(&azurestore.Config{
		AccountName: cloudfake.AzureAccount,
		Container:   cloudfake.AzureContainer,
		Endpoint:    backend.Endpoint("https://azure.test"),
		AccountKey:  storekit.NewSecret(cloudfake.AzureKey()),
	})
	require.NoError(t, err)
	t.Cleanup(plain.CloseIdleConnections)

	_, err = plain.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 1 << 20})
	require.Error(t, err, "its own transport has no host azure.test")
	assert.Len(t, network.Requests(), 1, "the nil transport did not reach the network")
}
