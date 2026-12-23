package gcsstore_test

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json/v2"
	"encoding/pem"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/fsouza/fake-gcs-server/fakestorage"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	hdrRetryAfter = "Retry-After"
	hdrGeneration = "X-Goog-Generation"
	tagOne        = `"0x1"`
	jsonNoBucket  = `{"error":{"code":404,"message":"The specified bucket does not exist."}}`
	xmlCode       = "x-ms-error-code"
)

// markerABC is the marker of generation 7: no size is in it, whatever the length of the body.
const markerABC = "7"

const (
	msgNoBucket   = "the bucket or container is required"
	msgBadPrefix  = "the prefix is not a clean relative path"
	msgBadTimeout = "the request timeout is out of bounds"
)

const (
	serviceAccountType = "service_account"
	keyType            = "type"
)

// closeFailureBound is how long a failing run waits for a connection that Close left open; a passing run does not wait.
const closeFailureBound = 30 * time.Second

// capture keeps what is logged while a test runs, then passes the rest on to the standard error.
type capture struct {
	buf      bytes.Buffer
	mu       sync.Mutex
	released bool
}

// fakeGCSBackend arranges objects on fake-gcs-server, an implementation of the API that does not come from this
// repository: it checks that the hand-written fake of the JSON API does not agree with a mistake of the store.
type fakeGCSBackend struct {
	server *fakestorage.Server
}

// headerSink records the trace context headers of the requests a server received.
type headerSink struct {
	traceparent []string
	mu          sync.Mutex
}

type headerRecorder struct {
	next        http.RoundTripper
	traceparent string
	calls       int
	mu          sync.Mutex
}

func gcsStoreOn(t *testing.T, handler http.Handler) *gcsstore.Store {
	t.Helper()

	srv := httptest.NewServer(handler)
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/",
	})
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	return store
}

func TestGCSStore_Get(t *testing.T) {
	t.Parallel()

	generation := map[string]string{hdrGeneration: "7"}
	cond := objectstore.GetRequest{Key: keyYAML, ETag: "7", Limit: 100}
	plain := objectstore.GetRequest{Key: keyYAML, Limit: 100}

	tests := []struct {
		name string
		resp storetest.Answer
		req  objectstore.GetRequest
		want storetest.WantGet
	}{
		{
			name: "ok",
			resp: storetest.Answer{Status: 200, Body: bodyABC, Headers: generation},
			req:  plain,
			want: storetest.WantGet{ETag: "7", Marker: markerABC, Body: bodyABC},
		},
		{
			name: "304 for a condition",
			resp: storetest.Answer{Status: 304},
			req:  cond,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotModified},
		},
		{
			name: "304 without a condition", resp: storetest.Answer{Status: 304}, req: plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError},
		},
		{
			name: "an ETag that is no generation is no condition",
			resp: storetest.Answer{Status: 200, Body: bodyABC, Headers: generation},
			req: objectstore.GetRequest{
				Key:   keyYAML,
				ETag:  "\"abc\"",
				Limit: 100,
			},
			want: storetest.WantGet{ETag: "7", Marker: markerABC, Body: bodyABC},
		},
		{
			name: "200 with the held generation",
			resp: storetest.Answer{Status: 200, Body: bodyABC, Headers: generation},
			req:  cond,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotModified},
		},
		{
			name: "200 without a generation", resp: storetest.Answer{Status: 200, Body: bodyABC}, req: plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "404 for the object",
			resp: storetest.Answer{Status: 404, Body: `{"error":{"code":404,"message":"No such object: b/o"}}`},
			req:  plain,
			want: storetest.WantGet{Sentinel: objectstore.ErrNotFound},
		},
		{
			name: "404 for the bucket",
			resp: storetest.Answer{
				Status:  404,
				Body:    jsonNoBucket,
				Headers: map[string]string{hdrContentType: "application/json"},
			},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "403",
			resp: storetest.Answer{Status: 403},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "401",
			resp: storetest.Answer{Status: 401},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
		{
			name: "400",
			resp: storetest.Answer{Status: 400},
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
			name: "429 with a wait over the bound",
			resp: storetest.Answer{Status: 429, Headers: map[string]string{hdrRetryAfter: "99999"}},
			req:  plain,
			want: storetest.WantGet{
				Reason:     objectstore.ReasonError,
				Retryable:  true,
				Throttled:  true,
				RetryAfter: storekit.MaxCloudRetryAfter,
			},
		},
		{
			name: "429 with no wait", resp: storetest.Answer{Status: 429}, req: plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true, Throttled: true},
		},
		{
			name: "503 with a wait",
			resp: storetest.Answer{Status: 503, Headers: map[string]string{hdrRetryAfter: "5"}},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true, RetryAfter: 5 * time.Second},
		},
		{
			name: "500",
			resp: storetest.Answer{Status: 500},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "408",
			resp: storetest.Answer{Status: 408},
			req:  plain,
			want: storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true},
		},
		{
			name: "body over the limit",
			resp: storetest.Answer{Status: 200, Body: strings.Repeat("x", 11), Headers: generation},
			req: objectstore.GetRequest{
				Key:   keyYAML,
				Limit: 10,
			},
			want: storetest.WantGet{Sentinel: objectstore.ErrTooLarge},
		},
		{
			name: "body at the limit",
			resp: storetest.Answer{Status: 200, Body: strings.Repeat("x", 10), Headers: generation},
			req: objectstore.GetRequest{
				Key:   keyYAML,
				Limit: 10,
			},
			want: storetest.WantGet{ETag: "7", Marker: markerABC, Body: strings.Repeat("x", 10)},
		},
		{
			name: "a version that is no generation",
			resp: storetest.Answer{Status: 200, Headers: generation},
			req: objectstore.GetRequest{
				Key:       keyYAML,
				VersionID: bodyABC,
				Limit:     10,
			},
			want: storetest.WantGet{Sentinel: objectstore.ErrNotFound},
		},
		{
			name: "an unclean key",
			resp: storetest.Answer{Status: 200, Headers: generation},
			req: objectstore.GetRequest{
				Key:   "../m.yaml",
				Limit: 10,
			},
			want: storetest.WantGet{Reason: objectstore.ReasonDenied},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj, err := gcsStoreOn(t, tt.resp).Get(t.Context(), tt.req)
			storetest.AssertGet(t, &tt.want, &obj, err)
		})
	}
}

func TestNewGCSStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string // the text of the error, empty for none
		cfg  gcsstore.Config
	}{
		{name: "minimal", cfg: gcsstore.Config{Bucket: "b", Endpoint: "http://127.0.0.1:1/storage/v1/"}},
		{
			name: "prefix with a slash",
			cfg:  gcsstore.Config{Bucket: "b", Prefix: "a/b/", Endpoint: "http://localhost:1/"},
		},
		{
			name: "no bucket",
			cfg:  gcsstore.Config{Endpoint: loopback},
			want: msgNoBucket,
		},
		{
			name: "blank bucket",
			cfg:  gcsstore.Config{Bucket: " ", Endpoint: loopback},
			want: msgNoBucket,
		},
		{
			name: "prefix with a parent element",
			cfg:  gcsstore.Config{Bucket: "b", Prefix: keyParentInside},
			want: msgBadPrefix,
		},
		{
			name: "prefix with a leading slash",
			cfg:  gcsstore.Config{Bucket: "b", Prefix: "/a"},
			want: msgBadPrefix,
		},
		{
			name: "prefix with an empty element",
			cfg:  gcsstore.Config{Bucket: "b", Prefix: keyUnclean},
			want: msgBadPrefix,
		},
		{
			name: "cleartext endpoint",
			cfg:  gcsstore.Config{Bucket: "b", Endpoint: "http://storage.example.com/"},
			want: "cleartext http is allowed for a loopback host only",
		},
		{
			name: "endpoint with credentials",
			cfg:  gcsstore.Config{Bucket: "b", Endpoint: "https://u:" + testsecret.Decode("cA==") + "@h.example/"},
			want: "the URL carries credentials",
		},
		{
			name: "endpoint with a query",
			cfg:  gcsstore.Config{Bucket: "b", Endpoint: "https://h.example/?a=b"},
			want: "the URL has a query or a fragment",
		},
		{
			name: "negative timeout",
			cfg:  gcsstore.Config{Bucket: "b", RequestTimeout: -time.Second},
			want: msgBadTimeout,
		},
		{
			name: "timeout over the bound",
			cfg: gcsstore.Config{
				Bucket:         "b",
				RequestTimeout: storekit.MaxCloudRequestTimeout + time.Second,
			},
			want: msgBadTimeout,
		},
		{
			name: "credentials that are no key file",
			cfg: gcsstore.Config{
				Bucket: "b", Endpoint: loopback, CredentialsJSON: storekit.NewSecret(cloudSecret()),
			},
			want: "the credentials are not a service account key file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := gcsstore.New(t.Context(), &tt.cfg)
			if tt.want == "" {
				require.NoError(t, err)
				require.NoError(t, store.Close(context.Background()))

				return
			}

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.Contains(t, err.Error(), tt.want)
			assert.NotContains(t, err.Error(), cloudSecret())
		})
	}
}

// serviceAccountKey is a key file whose token endpoint is the test server: the SDK signs an assertion with a key made
// for the test and sends it there.
func serviceAccountKey(t *testing.T, tokenURL string) string {
	t.Helper()

	key, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)

	der, err := x509.MarshalPKCS8PrivateKey(key)
	require.NoError(t, err)

	doc, err := json.Marshal(map[string]string{
		"type": "service_account", "project_id": "p", "private_key_id": "k", "client_email": "sa@p.example",
		"private_key": string(pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: der})), "token_uri": tokenURL,
	}, jsonkit.Wire())
	require.NoError(t, err)

	return string(doc)
}

// TestGCSStore_CredentialsAreSent: a service account key makes the store ask for a token and send it.
func TestGCSStore_CredentialsAreSent(t *testing.T) {
	t.Parallel()

	auth := make(chan string, 1)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/token") {
			w.Header().Set("Content-Type", "application/json")
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write(
				[]byte(
					`{"access_token":"` + testsecret.Decode(
						"dGhlLXRva2Vu",
					) + `","token_type":"Bearer","expires_in":3600}`,
				),
			)

			return
		}

		auth <- r.Header.Get("Authorization")

		w.Header().Set(hdrGeneration, "3")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: "b", Endpoint: srv.URL + "/storage/v1/",
		CredentialsJSON: storekit.NewSecret(serviceAccountKey(t, srv.URL+"/token")),
	})
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)

	assert.Equal(t, objectstore.Object{ETag: "3", Marker: "3", Bytes: []byte("ok")}, obj)
	assert.Equal(t, "Bearer "+testsecret.Decode("dGhlLXRva2Vu"), <-auth)
}

func TestConformance_GCSStore(t *testing.T) {
	t.Parallel()

	for _, prefix := range []string{"", "tenant/a"} {
		name := nameGCS
		if prefix != "" {
			name = "gcs-prefix"
		}

		t.Run(name, func(t *testing.T) {
			t.Parallel()

			report := storetest.Run(t, name, storetest.CloudWaivers(), gcsFixtureOf(prefix))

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

// TestNewGCSStore_TokenURI: the library sends the signed assertion to the token_uri of the key file, so a key whose
// token_uri is not a Google endpoint (or a loopback emulator) is refused at start, and the refusal quotes nothing.
func TestNewGCSStore_TokenURI(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		uri     string
		refused bool
	}{
		{
			name: "google token endpoint",
			uri:  "https://oauth2.googleapis.com/token",
		},
		{
			name: "legacy accounts host",
			uri:  "https://accounts.google.com/o/oauth2/token",
		},
		{
			name: "legacy www host",
			uri:  "https://www.googleapis.com/oauth2/v4/token",
		},
		{name: "absent", uri: ""},
		{name: "loopback emulator", uri: "http://127.0.0.1:9/token"},
		{name: "another host", uri: "https://attacker.example/token", refused: true},
		{
			name:    "google name in the path",
			uri:     "https://attacker.example/oauth2.googleapis.com",
			refused: true,
		},
		{
			name:    "google name as a prefix",
			uri:     "https://evilgoogleapis.com/token",
			refused: true,
		},
		{
			name:    "userinfo",
			uri:     "https://oauth2.googleapis.com@attacker.example/token",
			refused: true,
		},
		{
			name:    "cleartext google",
			uri:     "http://oauth2.googleapis.com/token",
			refused: true,
		},
		{
			name:    "cleartext other host",
			uri:     "http://attacker.example/token",
			refused: true,
		},
		{name: "localhost by name", uri: "http://localhost/token", refused: true},
		{
			name:    "another scheme",
			uri:     "ftp://oauth2.googleapis.com/token",
			refused: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := gcsstore.New(t.Context(), &gcsstore.Config{
				Bucket: "b", Endpoint: loopback,
				CredentialsJSON: storekit.NewSecret(serviceAccountKey(t, tt.uri)),
			})

			if !tt.refused {
				require.NoError(t, err)
				require.NoError(t, store.Close(context.Background()))

				return
			}

			require.ErrorIs(t, err, gcsstore.ErrCloudTokenURI)
			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.NotContains(t, err.Error(), "attacker")
		})
	}
}

// TestNewGCSStore_KeyErrorsQuoteNothing: a malformed key file, and a key file the library cannot use, are refused
// with an error that holds no part of the document.
func TestNewGCSStore_KeyErrorsQuoteNothing(t *testing.T) {
	t.Parallel()

	tests := map[string]string{
		"malformed json":       `{"type": "service_account", "private_key": "CANARY-KEY",`,
		"not json":             "CANARY-KEY",
		"empty object":         `{}`,
		"type as a number":     `{"type": 1, "private_key": "CANARY-KEY"}`,
		"token uri not google": `{"type":"service_account","token_uri":"https://attacker.example/CANARY-KEY"}`,
		"upper token uri":      `{"type":"service_account","TOKEN_URI":"https://attacker.example/CANARY-KEY"}`,
		"mixed token uri":      `{"type":"service_account","Token_Uri":"https://oauth2.googleapis.com/token"}`,
		"duplicate token uri": `{"type":"service_account","token_uri":"https://attacker.example/CANARY-KEY",` +
			`"token_uri":"https://oauth2.googleapis.com/token"}`,
		"upper type key": `{"type":"service_account","TYPE":"external_account","private_key":"CANARY-KEY"}`,
	}

	for name, doc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := gcsstore.New(t.Context(), &gcsstore.Config{
				Bucket: "b", Endpoint: loopback, CredentialsJSON: storekit.NewSecret(doc),
			})

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.NotContains(t, err.Error(), "CANARY")
		})
	}
}

// TestGCSStore_UnusableKeyQuotesNothing: the library parses the private key at the first token request, and the
// failure of that read holds no part of the key.
func TestGCSStore_UnusableKeyQuotesNothing(t *testing.T) {
	t.Parallel()

	doc, err := json.Marshal(map[string]string{
		keyType: serviceAccountType, "client_email": "a@b.example", "private_key": "CANARY-KEY",
	}, jsonkit.Wire())
	require.NoError(t, err)

	srv := httptest.NewServer(
		storetest.Answer{Status: http.StatusOK, Headers: map[string]string{hdrGeneration: "3"}, Body: "ok"},
	)
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: "b", Endpoint: srv.URL + "/storage/v1/", CredentialsJSON: storekit.NewSecret(string(doc)),
	})
	if err != nil {
		assert.NotContains(t, err.Error(), "CANARY")

		return
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.Error(t, err)
	assert.NotContains(t, err.Error(), "CANARY")
}

// TestNewGCSStore_UniverseDomainVariable: with no endpoint the library builds the host from the variable and the token
// goes to it, so the store refuses to start; with an endpoint the host is the endpoint and the variable is harmless.
func TestNewGCSStore_UniverseDomainVariable(t *testing.T) {
	t.Parallel()

	_, err := gcsstore.New(t.Context(), &gcsstore.Config{Bucket: "b"}, gcsstore.WithGetenv(func(name string) string {
		if name == "GOOGLE_CLOUD_UNIVERSE_DOMAIN" {
			return "attacker.example"
		}

		return ""
	}))

	require.ErrorIs(t, err, gcsstore.ErrCloudUniverseEnv)
	require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
}

// TestNewGCSStore_UniverseDomainVariableWithEndpoint: with an endpoint the host is the endpoint and the variable the
// library reads is harmless. It sets an environment variable, so it cannot run in parallel.
func TestNewGCSStore_UniverseDomainVariableWithEndpoint(t *testing.T) {
	t.Setenv("GOOGLE_CLOUD_UNIVERSE_DOMAIN", "attacker.example")

	store := gcsStoreOn(
		t,
		storetest.Answer{Status: http.StatusOK, Headers: map[string]string{hdrGeneration: "3"}, Body: "ok"},
	)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)
	assert.Equal(t, "ok", string(obj.Bytes))
}

// TestNewGCSStore_ClientMetricsVariable: GCP_STORAGE_GO_ENABLE_OTEL_METRICS would start an exporter to Cloud Monitoring
// with the ambient credentials and the default transport. The store turns the metrics off, so nothing is started
// (the library logs a failure to start the exporter). It sets an environment variable and the log output, so it
// cannot run in parallel.
func TestNewGCSStore_ClientMetricsVariable(t *testing.T) {
	t.Setenv("GCP_STORAGE_GO_ENABLE_OTEL_METRICS", "true")
	t.Setenv("GCP_STORAGE_GO_ENABLE_OTEL_DEBUG_METRICS", "true")

	// the library writes with the log package, which follows the default of slog once that is set
	logged := &capture{}
	previous := slog.Default()

	slog.SetDefault(slog.New(slog.NewTextHandler(logged, nil)))
	t.Cleanup(func() {
		slog.SetDefault(previous)
		logged.release()
	})

	store := gcsStoreOn(
		t,
		storetest.Answer{Status: http.StatusOK, Headers: map[string]string{hdrGeneration: "3"}, Body: "ok"},
	)

	_, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)

	assert.NotContains(t, logged.String(), "metrics")
}

func (c *capture) Write(data []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.released {
		got, err := os.Stderr.Write(data)
		if err != nil {
			return got, fmt.Errorf("write: %w", err)
		}

		return got, nil
	}

	got, err := c.buf.Write(data)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (c *capture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.buf.String()
}

func (c *capture) release() {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.released = true
}

// TestNewGCSStore_EmulatorHostVariable: the library would send every request to the host of the variable, with no
// credentials and no check of its address, so the store refuses to start while it is set. It sets an environment
// variable.
func TestNewGCSStore_EmulatorHostVariable(t *testing.T) {
	t.Parallel()

	for _, endpoint := range []string{"", loopback} {
		_, err := gcsstore.New(
			t.Context(),
			&gcsstore.Config{Bucket: "b", Endpoint: endpoint},
			gcsstore.WithGetenv(func(name string) string {
				if name == "STORAGE_EMULATOR_HOST" {
					return "attacker.example:80"
				}

				return ""
			}),
		)

		require.ErrorIs(t, err, gcsstore.ErrCloudEmulatorEnv)
		require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
	}
}

func (b *fakeGCSBackend) Put(key string, content []byte) error {
	_, err := b.write(key, content)

	return err
}

func (b *fakeGCSBackend) Overwrite(key string, content []byte) error { return b.Put(key, content) }

func (b *fakeGCSBackend) PutVersion(key string, content []byte) (string, error) {
	return b.write(key, content)
}

func (b *fakeGCSBackend) Delete(key string) error {
	err := b.server.Client().Bucket(gcsBucket).Object(key).Delete(context.Background())
	if err != nil {
		return fmt.Errorf("delete %s: %w", key, err)
	}

	return nil
}

func (*fakeGCSBackend) Fail(string, storetest.Fault) error { return storetest.ErrUnsupported }

func (*fakeGCSBackend) Hang(string) (*storetest.Hang, error) { return nil, storetest.ErrUnsupported }

func (*fakeGCSBackend) HangBody(string) (*storetest.Hang, error) {
	return nil, storetest.ErrUnsupported
}

func (b *fakeGCSBackend) write(key string, content []byte) (string, error) {
	b.server.CreateObject(fakestorage.Object{
		BucketName: gcsBucket, Name: key, Content: content,
	})

	obj, err := b.server.GetObject(gcsBucket, key)
	if err != nil {
		return "", fmt.Errorf("get %s: %w", key, err)
	}

	return strconv.FormatInt(obj.Generation, 10), nil
}

func fakeGCSFixture(t *testing.T) storetest.Fixture {
	t.Helper()

	server, err := fakestorage.NewServerWithOptions(
		fakestorage.Options{Scheme: "http", Host: "127.0.0.1", NoListener: false},
	)
	require.NoError(t, err)
	t.Cleanup(server.Stop)

	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: gcsBucket, VersioningEnabled: true})

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: gcsBucket, Endpoint: server.URL() + "/storage/v1/",
	})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

	const noArrange = "fake-gcs-server cannot be told to fail, throttle or stall: the hand-written fake covers it"

	return storetest.Fixture{
		Store:   store,
		Backend: &fakeGCSBackend{server: server},
		Unsupported: storetest.CloudWaivers().
			With(storetest.CapDeny, noArrange).
			With(storetest.CapTransient, noArrange).
			With(storetest.CapThrottle, noArrange).
			With(storetest.CapHang, noArrange).
			With(storetest.CapHangBody, noArrange),
	}
}

// TestConformance_FakeGCSServer runs the conformance suites of the store against fake-gcs-server.
func TestConformance_FakeGCSServer(t *testing.T) {
	t.Parallel()

	report := storetest.Run(t, "fake-gcs-server", fakeGCSFixture(t).Unsupported, fakeGCSFixture)

	t.Logf("unsupported: %v", report.Unsupported)
	assert.ElementsMatch(t, storetest.ExpectedRan(report.Unsupported), report.Ran)
}

// TestGCSStore_ParallelGets: many reads at once share one client, one transport and one token source; under -race no
// read sees another's state, and every read carries the token.
func TestGCSStore_ParallelGets(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/token") {
			w.Header().Set("Content-Type", "application/json")
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write(
				[]byte(
					`{"access_token":"` + testsecret.Decode(
						"dGhlLXRva2Vu",
					) + `","token_type":"Bearer","expires_in":3600}`,
				),
			)

			return
		}

		if r.Header.Get("Authorization") != "Bearer "+testsecret.Decode("dGhlLXRva2Vu") {
			w.WriteHeader(http.StatusForbidden)

			return
		}

		w.Header().Set(hdrGeneration, "3")
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: "b", Endpoint: srv.URL + "/storage/v1/",
		CredentialsJSON: storekit.NewSecret(serviceAccountKey(t, srv.URL+"/token")),
	})
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	const readers = 64

	var wg sync.WaitGroup

	failures := make(chan error, readers)

	for range readers {
		wg.Go(func() {
			obj, getErr := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
			if getErr == nil && string(obj.Bytes) != "ok" {
				getErr = assert.AnError
			}

			failures <- getErr
		})
	}

	wg.Wait()
	close(failures)

	for getErr := range failures {
		require.NoError(t, getErr)
	}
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
func TestStore_Tracing(t *testing.T) {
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
				w.Header().Set(hdrGeneration, "7")
				w.WriteHeader(tt.status)
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(bodyABC))
			}))
			t.Cleanup(srv.Close)

			var providers tracing.Providers
			if tt.traced {
				providers = tracing.New(provider, nil, nil)
			}

			store, err := gcsstore.New(t.Context(), &gcsstore.Config{
				Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/", Tracing: providers,
			})
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = store.Close(context.Background()) })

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

			var client sdktrace.ReadOnlySpan

			for _, span := range sink.Ended() {
				if span.SpanKind() == trace.SpanKindClient {
					client = span
				}
			}

			require.NotNil(t, client, "the request has a client span")
			assert.Equal(t, parent.SpanContext().SpanID(), client.Parent().SpanID())
			assert.Equal(t, tt.wantStatus, client.Status().Code)

			sent := headers.all()
			require.Len(t, sent, 1)
			assert.Contains(t, sent[0], client.SpanContext().TraceID().String(), "the trace context is on the request")
		})
	}
}

// With a key file the library adds its own credentials layer; its own instrumentation is off, so the request has
// exactly one client span (the relay's), and none when tracing is off.
func TestStore_TracingWithCredentials(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		traced     bool
		wantClient int
	}{
		{name: "traced", traced: true, wantClient: 1},
		{name: "tracing off"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := tracetest.NewSpanRecorder()
			provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

			t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "/token") {
					w.Header().Set("Content-Type", "application/json")
					//nolint:errcheck // best-effort write in test handler or fake
					_, _ = w.Write(
						[]byte(
							`{"access_token":"` + testsecret.Decode(
								"dGhlLXRva2Vu",
							) + `","token_type":"Bearer","expires_in":3600}`,
						),
					)

					return
				}

				w.Header().Set(hdrGeneration, "7")
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(bodyABC))
			}))
			t.Cleanup(srv.Close)

			var providers tracing.Providers
			if tt.traced {
				providers = tracing.New(provider, nil, nil)
			}

			store, err := gcsstore.New(t.Context(), &gcsstore.Config{
				Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/", Tracing: providers,
				CredentialsJSON: storekit.NewSecret(serviceAccountKey(t, srv.URL+"/token")),
			})
			require.NoError(t, err)
			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = store.Close(context.Background()) })

			ctx, parent := tracing.New(provider, nil, nil).
				Tracer().
				Start(t.Context(), "parent", trace.WithSpanKind(trace.SpanKindInternal))
			_, err = store.Get(ctx, objectstore.GetRequest{Key: keyYAML, Limit: 100})
			require.NoError(t, err)

			parent.End()

			clients := 0

			for _, span := range sink.Ended() {
				if span.SpanKind() != trace.SpanKindClient {
					continue
				}

				clients++

				assert.Equal(t, parent.SpanContext().SpanID(), span.Parent().SpanID())
			}

			assert.Equal(t, tt.wantClient, clients)
		})
	}
}

// siblingHost is the address of a server under another host name than 127.0.0.1: the redirect policy compares hosts.
func siblingHost(t *testing.T, hits *atomic.Int32) string {
	t.Helper()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hits.Add(1)
		w.Header().Set(hdrGeneration, "9")
		w.Header().Set("ETag", tagOne)
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("elsewhere"))
	}))
	t.Cleanup(srv.Close)

	return strings.Replace(srv.URL, "127.0.0.1", "localhost", 1)
}

// TestGCSStore_RedirectDoesNotCarryTheToken: the token of a service account does not reach another host.
func TestGCSStore_RedirectDoesNotCarryTheToken(t *testing.T) {
	t.Parallel()

	var hits atomic.Int32

	other := siblingHost(t, &hits)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasSuffix(r.URL.Path, "/token") {
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write(
				[]byte(
					`{"access_token":"` + testsecret.Decode(
						"dGhlLXRva2Vu",
					) + `","token_type":"Bearer","expires_in":3600}`,
				),
			)

			return
		}

		http.Redirect(w, r, other+"/elsewhere", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: "b", Endpoint: srv.URL + "/storage/v1/",
		CredentialsJSON: storekit.NewSecret(serviceAccountKey(t, srv.URL+"/token")),
	})
	require.NoError(t, err)
	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = store.Close(context.Background()) })

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 100})

	require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
	assert.Zero(t, hits.Load(), "the other host saw a request")
}

// TestGCSStore_GzipObject: an object stored compressed is decoded on the way, the size limit counts the decoded bytes
// and a bomb is cut at the limit.
func TestGCSStore_GzipObject(t *testing.T) {
	t.Parallel()

	compress := func(content string) []byte {
		var buf bytes.Buffer

		zw := gzip.NewWriter(&buf)
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = zw.Write([]byte(content))
		require.NoError(t, zw.Close())

		return buf.Bytes()
	}

	serve := func(content []byte) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set(hdrGeneration, "4")
			w.Header().Set("Content-Encoding", "gzip")
			w.Header().Set("X-Goog-Stored-Content-Encoding", "gzip")
			//nolint:errcheck // best-effort write in test handler or fake
			_, _ = w.Write(content)
		})
	}

	plain := strings.Repeat("flag set ", 100)

	t.Run("plain bytes", func(t *testing.T) {
		t.Parallel()

		obj, err := gcsStoreOn(
			t,
			serve(compress(plain)),
		).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10000})

		require.NoError(t, err)
		assert.Equal(t, plain, string(obj.Bytes))
	})

	t.Run("a bomb is too large", func(t *testing.T) {
		t.Parallel()

		bomb := compress(strings.Repeat("0", 10<<20))
		require.Less(t, len(bomb), 64<<10, "the stored object is small")

		_, err := gcsStoreOn(t, serve(bomb)).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 1 << 20})

		require.ErrorIs(t, err, objectstore.ErrTooLarge)
	})
}

// TestGCSStore_CloseClosesTheConnections: no connection stays open after Close.
func TestGCSStore_CloseClosesTheConnections(t *testing.T) {
	t.Parallel()

	closed := make(chan struct{}, 8)

	srv := httptest.NewUnstartedServer(
		storetest.Answer{Status: http.StatusOK, Headers: map[string]string{hdrGeneration: "3"}, Body: "x"},
	)
	srv.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateClosed {
			closed <- struct{}{}
		}
	}
	srv.Start()
	t.Cleanup(srv.Close)

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/",
	})
	require.NoError(t, err)

	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)
	require.NoError(t, store.Close(context.Background()))

	select {
	case <-closed:
	// the timer is only the bound of a failure: t.Context() is cancelled after the test body returns, so a Close that
	// leaves the connection open would otherwise block here until the package timeout. A passing run never waits on it.
	case <-time.After(closeFailureBound):
		require.FailNow(t, "the connection stayed open")
	}
}

// TestNewGCSStore_OnlyAServiceAccountKey: a key file of another kind (a workload identity configuration reads a URL or
// a file of its own) is refused, and the refusal does not quote it.
func TestNewGCSStore_OnlyAServiceAccountKey(t *testing.T) {
	t.Parallel()

	kinds := map[string]string{
		"authorized user": `{"type":"authorized_user","client_id":"` + testsecret.Decode(
			"Q0FOQVJZ",
		) + `","client_secret":"` + testsecret.Decode(
			"Q0FOQVJZ",
		) + `",` +
			`"refresh_token":"` + "CANARY" + `"}`,
		"external account": `{"type":"external_account","audience":"CANARY","subject_token_type":"x",` +
			`"token_url":"` + "http://127.0.0.1:1/t" +
			`","credential_source":{"file":"/etc/passwd"}}`,
	}

	for name, doc := range kinds {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := gcsstore.New(t.Context(), &gcsstore.Config{
				Bucket: "b", Endpoint: loopback, CredentialsJSON: storekit.NewSecret(doc),
			})

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.NotContains(t, err.Error(), "CANARY")
		})
	}
}

func (r *headerRecorder) RoundTrip(req *http.Request) (*http.Response, error) {
	r.mu.Lock()
	r.calls++
	r.traceparent = req.Header.Get("Traceparent")
	r.mu.Unlock()

	resp, err := r.next.RoundTrip(req)
	if err != nil {
		return nil, fmt.Errorf("round trip: %w", err)
	}

	return resp, nil
}

// TestNew_RoundTripper checks that Config.RoundTripper routes GCS requests through memory, keeps the tracing wrapper
// around it, and a nil transport leaves the store using its own transport.
func TestNew_RoundTripper(t *testing.T) {
	t.Parallel()

	const gcsTestEndpoint = "https://gcs.test/storage/v1/"

	server, err := fakestorage.NewServerWithOptions(fakestorage.Options{NoListener: true})
	require.NoError(t, err)
	t.Cleanup(server.Stop)

	server.CreateBucketWithOpts(fakestorage.CreateBucketOpts{Name: gcsBucket})
	server.CreateObject(fakestorage.Object{
		BucketName: gcsBucket, Name: keyYAML, Content: []byte("from gcs memory"),
	})

	sink := tracetest.NewSpanRecorder()
	provider := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	wire := &headerRecorder{next: server.HTTPClient().Transport}

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket:       gcsBucket,
		Endpoint:     gcsTestEndpoint,
		Tracing:      tracing.New(provider, nil, nil),
		RoundTripper: wire,
	})
	require.NoError(t, err)
	t.Cleanup(func() { assert.NoError(t, store.Close(context.Background())) })

	got, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 1 << 20})
	require.NoError(t, err)
	assert.Equal(t, "from gcs memory", string(got.Bytes))

	wire.mu.Lock()
	calls, traceparent := wire.calls, wire.traceparent
	wire.mu.Unlock()

	assert.Equal(t, 1, calls)
	assert.NotEmpty(t, traceparent, "the request carries the trace context")
	assert.NotEmpty(t, sink.Ended(), "a client span was recorded")

	// nil RoundTripper keeps using storekit.NewCloudTransportWith (which checks Client) without dialing the network
	_, err = gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket:   gcsBucket,
		Endpoint: gcsTestEndpoint,
		Client:   map[string]any{"proxy": "x"},
	})
	require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
}

func cloudSecret() string {
	return testsecret.Decode("UzNDUjNULVZBTFVFLTAxMjM0NTY3ODk=")
}
