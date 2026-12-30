package configmapstore_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers/kubefake"
	"github.com/blackbirdworks/semaphore/testhelpers/memhttp"
)

// TestStore_Get_Content: the value, the ETag, the modification time and what moves them.
const keyA = "a.yaml"

func TestNewConfigMapStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		mod     func(*configmapstore.Config)
		wantErr error
		name    string
	}{
		{name: "valid", mod: func(*configmapstore.Config) {}},
		{
			name: "no namespace", mod: func(c *configmapstore.Config) { c.Namespace = "" },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "an upper case namespace", mod: func(c *configmapstore.Config) { c.Namespace = "Flags" },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "a namespace with a dot", mod: func(c *configmapstore.Config) { c.Namespace = "a.b" },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name:    "a namespace of 64 characters",
			mod:     func(c *configmapstore.Config) { c.Namespace = strings.Repeat("a", 64) },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "no ConfigMap", mod: func(c *configmapstore.Config) { c.ConfigMap = "" },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "a ConfigMap with a slash", mod: func(c *configmapstore.Config) { c.ConfigMap = "a/b" },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "a ConfigMap that is a parent path", mod: func(c *configmapstore.Config) { c.ConfigMap = ".." },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "a ConfigMap that starts with a hyphen", mod: func(c *configmapstore.Config) { c.ConfigMap = "-a" },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "a ConfigMap with an empty label", mod: func(c *configmapstore.Config) { c.ConfigMap = "a..b" },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name:    "a ConfigMap of 254 characters",
			mod:     func(c *configmapstore.Config) { c.ConfigMap = strings.Repeat("a", 63) + strings.Repeat(".bbbb", 40) },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "a negative timeout", mod: func(c *configmapstore.Config) { c.RequestTimeout = -time.Second },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name:    "a timeout above the bound",
			mod:     func(c *configmapstore.Config) { c.RequestTimeout = storekit.MaxCloudRequestTimeout + time.Second },
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "a cleartext endpoint on another host", mod: func(c *configmapstore.Config) {
				c.Endpoint = "http://kube.example.com"
			},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "an endpoint with credentials", mod: func(c *configmapstore.Config) {
				c.Endpoint = "https://user:" + testsecret.Decode("cGFzcw==") + "@kube.example.com"
			},
			wantErr: objectstore.ErrInvalidConfig,
		},
		{
			name: "a token file without an endpoint", mod: func(c *configmapstore.Config) {
				c.Endpoint, c.TokenFile = "", "/run/token"
			},
			wantErr: configmapstore.ErrAccessMode,
		},
		{
			name: "a CA bundle without an endpoint", mod: func(c *configmapstore.Config) {
				c.Endpoint, c.CABundlePEM = "", []byte("x")
			},
			wantErr: configmapstore.ErrAccessMode,
		},
		{
			name: "outside a cluster", mod: func(c *configmapstore.Config) {
				c.Endpoint = ""
				c.LookupEnv = func(string) (string, bool) { return "", false }
			},
			wantErr: configmapstore.ErrNotInCluster,
		},
		{
			name: "a CA bundle that holds no certificate", mod: func(c *configmapstore.Config) {
				c.Endpoint, c.CABundlePEM = "https://kube.example.com", []byte("not a certificate")
			},
			wantErr: configmapstore.ErrTLS,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv := startAPI(t)
			cfg := &configmapstore.Config{Namespace: nsName, ConfigMap: cmName, Endpoint: srv.URL}
			tt.mod(cfg)

			store, err := configmapstore.New(cfg)

			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, store)
			} else {
				require.NoError(t, err)
				require.NoError(t, store.Close(context.Background()))
			}

			assert.Empty(t, api.Requests(), "no request is sent by the constructor")
		})
	}
}

func TestConfigMapStore_Get_Wire(t *testing.T) {
	t.Parallel()

	longName := strings.Repeat("a", 63) + "." + strings.Repeat("b", 63) + "." + strings.Repeat("c", 63) + "." +
		strings.Repeat("d", 61)

	tests := []struct {
		name      string
		namespace string
		configMap string
		wantPath  string
	}{
		{
			name: "plain names", namespace: "default", configMap: "flags",
			wantPath: "/api/v1/namespaces/default/configmaps/flags",
		},
		{
			name: "dots and hyphens", namespace: "team-a1", configMap: "flag-sets.v2",
			wantPath: "/api/v1/namespaces/team-a1/configmaps/flag-sets.v2",
		},
		{
			name: "digits only", namespace: "1", configMap: "2.3",
			wantPath: "/api/v1/namespaces/1/configmaps/2.3",
		},
		{
			name: "the longest valid names", namespace: strings.Repeat("n", 63), configMap: longName,
			wantPath: "/api/v1/namespaces/" + strings.Repeat("n", 63) + "/configmaps/" + longName,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv := startAPI(t)
			api.Create(tt.namespace, tt.configMap, map[string]string{keyFlags: bodyFlags})

			store := storeOn(
				t,
				srv.URL,
				func(c *configmapstore.Config) { c.Namespace, c.ConfigMap = tt.namespace, tt.configMap },
			)

			obj, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)
			assert.Equal(t, bodyFlags, string(obj.Bytes))

			seen := api.Requests()
			require.Len(t, seen, 1, "one request for one Get")
			assert.Equal(t, http.MethodGet, seen[0].Method)
			assert.Equal(t, tt.wantPath, seen[0].URI, "the request line, as it was sent")
			assert.Equal(t, "application/json", seen[0].Accept)
			assert.Equal(t, "semaphore", seen[0].UserAgent)
			assert.Empty(t, seen[0].Authorization, "no token is configured")
		})
	}
}

func TestConfigMapStore_Get_Answers(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange        func(api interface{ Fail(int) })
		name           string
		key            string
		wantSentinel   error
		wantReason     string
		wantRetryAfter time.Duration
		wantRetryable  bool
		wantThrottled  bool
		missingMap     bool
	}{
		{name: "401", arrange: func(a interface{ Fail(int) }) { a.Fail(401) }, wantReason: objectstore.ReasonDenied},
		{name: "403", arrange: func(a interface{ Fail(int) }) { a.Fail(403) }, wantReason: objectstore.ReasonDenied},
		{name: "400", arrange: func(a interface{ Fail(int) }) { a.Fail(400) }, wantReason: objectstore.ReasonDenied},
		{
			name: "500", arrange: func(a interface{ Fail(int) }) { a.Fail(500) }, wantReason: objectstore.ReasonError,
			wantRetryable: true,
		},
		{
			name: "503", arrange: func(a interface{ Fail(int) }) { a.Fail(503) }, wantReason: objectstore.ReasonError,
			wantRetryable: true,
		},
		{
			name: "408", arrange: func(a interface{ Fail(int) }) { a.Fail(408) }, wantReason: objectstore.ReasonError,
			wantRetryable: true,
		},
		{
			name: "the ConfigMap does not exist", missingMap: true, wantSentinel: configmapstore.ErrConfigMapMissing,
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{name: "the key does not exist", key: "other.yaml", wantSentinel: objectstore.ErrNotFound},
		{name: "a key that is refused", key: "../x", wantReason: objectstore.ReasonDenied},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv := startAPI(t)
			if !tt.missingMap {
				api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})
			}

			if tt.arrange != nil {
				tt.arrange(api)
			}

			key := tt.key
			if key == "" {
				key = keyFlags
			}

			store := storeOn(t, srv.URL, nil)

			obj, err := read(t.Context(), store, key, "")

			assert.Equal(t, objectstore.Object{}, obj)

			if tt.wantSentinel != nil {
				require.ErrorIs(t, err, tt.wantSentinel)

				if tt.wantReason == "" {
					return
				}
			}

			fetchErr, ok := errorAs(err)
			require.True(t, ok, "%v", err)
			assert.Equal(t, tt.wantReason, fetchErr.Reason)
			assert.Equal(t, tt.wantRetryable, fetchErr.Retryable)
			assert.Equal(t, tt.wantThrottled, fetchErr.Throttled)
			assert.Equal(t, tt.wantRetryAfter, fetchErr.RetryAfter)

			wantRequests := 1
			if tt.key == "../x" {
				wantRequests = 0
			}

			assert.Len(t, api.Requests(), wantRequests, "client-go does not retry")
		})
	}
}

// TestConfigMapStore_Get_FaultsAndRecovery is what the fault cases of the conformance suite check for a store that
// reads one object: the class of the failure for an unconditional and a conditional read, and, once the fault is
// cleared, the read with the old ETag is "not modified" (the answer is the same state).
func TestConfigMapStore_Get_FaultsAndRecovery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		arrange       func(api *kubefake.Server)
		name          string
		wantReason    string
		wantRetryable bool
		wantThrottled bool
	}{
		{
			name: "refused", arrange: func(api *kubefake.Server) { api.Fail(http.StatusForbidden) },
			wantReason: objectstore.ReasonDenied,
		},
		{
			name: "a server error", arrange: func(api *kubefake.Server) { api.Fail(http.StatusServiceUnavailable) },
			wantReason: objectstore.ReasonError, wantRetryable: true,
		},
		{
			name: "throttled", arrange: func(api *kubefake.Server) { api.Throttle(1) },
			wantReason: objectstore.ReasonError, wantRetryable: true, wantThrottled: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv := startAPI(t)
			api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

			store := storeOn(t, srv.URL, nil)

			first, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err)

			tt.arrange(api)

			for _, etag := range []string{"", first.ETag} {
				_, err = read(t.Context(), store, keyFlags, etag)

				fetchErr, ok := errorAs(err)
				require.True(t, ok, "%v", err)
				assert.Equal(t, tt.wantReason, fetchErr.Reason)
				assert.Equal(t, tt.wantRetryable, fetchErr.Retryable)
				assert.Equal(t, tt.wantThrottled, fetchErr.Throttled)
			}

			api.Fail(0)
			api.Throttle(0)

			again, err := read(t.Context(), store, keyFlags, "")
			require.NoError(t, err, "recovered")
			assert.Equal(t, bodyFlags, string(again.Bytes))

			_, err = read(t.Context(), store, keyFlags, first.ETag)
			require.ErrorIs(t, err, objectstore.ErrNotModified, "recovered: the ETag is still the one of the content")
		})
	}
}

// TestConfigMapStore_Get_Throttled: a 429 is one request, however long the API server asks to wait: client-go does
// not wait and retry inside the call, and the wait handed on is bounded.
func TestConfigMapStore_Get_Throttled(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		retryAfter     int
		wantRetryAfter time.Duration
	}{
		{name: "a short wait", retryAfter: 7, wantRetryAfter: 7 * time.Second},
		{name: "20 minutes in full", retryAfter: 1200, wantRetryAfter: 20 * time.Minute},
		{name: "a day in full", retryAfter: 86400, wantRetryAfter: 24 * time.Hour},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv := startAPI(t)
			api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})
			api.Throttle(tt.retryAfter)

			store := storeOn(t, srv.URL, nil)

			_, err := read(t.Context(), store, keyFlags, "")

			fetchErr, ok := errorAs(err)
			require.True(t, ok, "%v", err)
			assert.True(t, fetchErr.Throttled)
			assert.True(t, fetchErr.Retryable)
			assert.Equal(t, objectstore.ReasonError, fetchErr.Reason)
			assert.Equal(t, tt.wantRetryAfter, fetchErr.RetryAfter)
			assert.Len(t, api.Requests(), 1, "one request: no wait for the Retry-After inside the call")
		})
	}
}

func TestConfigMapStore_Get_Ended(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr error
		name    string
		timeout time.Duration
	}{
		{name: "cancelled", wantErr: context.Canceled},
		{name: "the request timeout of the store", timeout: time.Millisecond, wantErr: context.DeadlineExceeded},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			api, srv := startAPI(t)
			api.Create(nsName, cmName, map[string]string{keyFlags: bodyFlags})

			store := storeOn(t, srv.URL, func(c *configmapstore.Config) { c.RequestTimeout = tt.timeout })
			ctx, cancel := context.WithCancel(t.Context())

			t.Cleanup(cancel)

			if tt.timeout == 0 {
				cancel()
			} else {
				// the API server does not answer until the client gives up
				api.Hold(func(ctx context.Context) error {
					<-ctx.Done()

					return ctx.Err()
				})
			}

			_, err := read(ctx, store, keyFlags, "")

			require.ErrorIs(t, err, tt.wantErr)

			fetchErr, ok := errorAs(err)
			require.True(t, ok)
			assert.True(t, fetchErr.Retryable)
		})
	}
}

func TestConfigMapStore_Get_Content(t *testing.T) {
	t.Parallel()

	api, srv := startAPI(t)
	api.Create(nsName, cmName, map[string]string{keyA: "a: 1\n", "b.yaml": "b: 1\n"})
	api.SetKey(nsName, cmName, "bin.dat", []byte{0xff, 0xfe, 0x00})

	store := storeOn(t, srv.URL, nil)

	first, err := read(t.Context(), store, keyA, "")
	require.NoError(t, err)
	assert.Equal(t, "a: 1\n", string(first.Bytes))
	assert.Equal(
		t,
		clocktest.Instant(),
		first.Modified,
		"the creation time of the ConfigMap: Kubernetes has none per key",
	)
	assert.NotEmpty(t, first.ETag)

	binary, err := read(t.Context(), store, "bin.dat", "")
	require.NoError(t, err)
	assert.Equal(t, []byte{0xff, 0xfe, 0x00}, binary.Bytes, "a key of binaryData is read like one of data")

	// the resourceVersion of the ConfigMap moves with every write, whatever the key
	before := api.ResourceVersion(nsName, cmName)

	api.SetKey(nsName, cmName, "b.yaml", []byte("b: 2\n"))
	assert.NotEqual(t, before, api.ResourceVersion(nsName, cmName))

	_, err = read(t.Context(), store, keyA, first.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "another key changed: this one is unchanged")

	api.SetKey(nsName, cmName, keyA, []byte("a: 2\n"))

	changed, err := read(t.Context(), store, keyA, first.ETag)
	require.NoError(t, err)
	assert.Equal(t, "a: 2\n", string(changed.Bytes))
	assert.NotEqual(t, first.ETag, changed.ETag)

	// the same bytes written again: a new resourceVersion, the same ETag
	api.SetKey(nsName, cmName, keyA, []byte("a: 2\n"))

	_, err = read(t.Context(), store, keyA, changed.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified)

	// the limit
	_, err = store.Get(t.Context(), objectstore.GetRequest{Key: keyA, Limit: 2})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)

	// a ConfigMap that was deleted and made again
	api.DeleteConfigMap(nsName, cmName)

	_, err = read(t.Context(), store, keyA, changed.ETag)
	require.ErrorIs(
		t,
		err,
		configmapstore.ErrConfigMapMissing,
		"the container is missing: a failure, not a missing object",
	)

	api.Create(nsName, cmName, map[string]string{keyA: "a: 2\n"})

	_, err = read(t.Context(), store, keyA, changed.ETag)
	require.ErrorIs(t, err, objectstore.ErrNotModified, "the same content in a new ConfigMap is the same state")
}

// TestStore_Get_NotAConfigMap: an answer that is no ConfigMap is a failure of the moment, never content.
func TestConfigMapStore_Get_NotAConfigMap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
	}{
		{name: "another kind", body: `{"kind":"Status","apiVersion":"v1","data":{"flags.yaml":"x"}}`},
		{name: "not JSON", body: `<html>proxy</html>`},
		{name: "no kind", body: `{"data":{"flags.yaml":"x"}}`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(tt.body))
			}))
			t.Cleanup(srv.Close)

			store := storeOn(t, srv.URL, nil)

			obj, err := read(t.Context(), store, keyFlags, "")

			require.ErrorIs(t, err, configmapstore.ErrNotConfigMap)
			assert.Equal(t, objectstore.Object{}, obj)

			fetchErr, ok := errorAs(err)
			require.True(t, ok)
			assert.True(t, fetchErr.Retryable)
		})
	}
}

func TestConfigMapStore_Format(t *testing.T) {
	t.Parallel()

	_, srv := startAPI(t)
	store := storeOn(t, srv.URL, nil)

	assert.Equal(t, "ConfigMapStore{flags-ns/flag-sets}", formatted(store))
}

// A RoundTripper in the config routes ConfigMap requests through memory instead of a real socket, keeps the tracing
// wrapper around it, and a nil transport leaves the store using its own.
func TestNew_RoundTripper(t *testing.T) {
	t.Parallel()

	sink := tracetest.NewSpanRecorder()
	provider := trace.NewTracerProvider(trace.WithSpanProcessor(sink))

	t.Cleanup(func() { assert.NoError(t, provider.Shutdown(context.WithoutCancel(t.Context()))) })

	api := kubefake.New()
	api.Create(nsName, cmName, map[string]string{keyFlags: "from memory"})

	network := memhttp.New()
	network.HandleStream("kube.test", api)

	store, err := configmapstore.New(&configmapstore.Config{
		Namespace:    nsName,
		ConfigMap:    cmName,
		Endpoint:     "https://kube.test",
		Tracing:      tracing.New(provider, nil, nil),
		RoundTripper: network,
	})
	require.NoError(t, err)
	t.Cleanup(store.CloseIdleConnections)

	got, err := read(t.Context(), store, keyFlags, "")
	require.NoError(t, err)
	assert.Equal(t, "from memory", string(got.Bytes))

	require.Len(t, network.Requests(), 1)
	assert.NotEmpty(t, sink.Ended(), "a client span was recorded")

	plain, err := configmapstore.New(&configmapstore.Config{
		Namespace: nsName,
		ConfigMap: cmName,
		Endpoint:  "https://kube.test",
	})
	require.NoError(t, err)
	t.Cleanup(plain.CloseIdleConnections)

	_, err = read(t.Context(), plain, keyFlags, "")
	require.Error(t, err, "its own transport has no host kube.test")
	assert.Len(t, network.Requests(), 1, "the nil transport did not reach the network")

	kubeconfig := kubeconfigOf(
		t, kubeCtx, clusterOf("c", "https://kube.test", ""), userOf("u", "t"), [3]string{kubeCtx, "c", "u"},
	)
	kstore, err := onKubeconfig(t, kubeconfig, "", func(cfg *configmapstore.Config) {
		cfg.RoundTripper = network
	})
	require.NoError(t, err)

	got, err = read(t.Context(), kstore, keyFlags, "")
	require.NoError(t, err)
	assert.Equal(t, "from memory", string(got.Bytes))
	assert.Len(t, network.Requests(), 2)
}
