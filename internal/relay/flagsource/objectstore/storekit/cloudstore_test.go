package storekit_test

import (
	"bytes"
	"context"
	"encoding/json/jsontext"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

const (
	serviceAccountType = "service_account"
	keyType            = "type"
)

const (
	hdrRetryAfter = "Retry-After"
	hdrGeneration = "X-Goog-Generation"
	tagOne        = `"0x1"`
	jsonNoBucket  = `{"error":{"code":404,"message":"The specified bucket does not exist."}}`
	xmlCode       = "x-ms-error-code"
)

// TestCloudStore_NeverPrintsASecret: no way to print, encode or log the settings or the stores shows a credential.
func TestCloudStore_NeverPrintsASecret(t *testing.T) {
	t.Parallel()

	secret := storekit.NewSecret(cloudSecret())
	gcsCfg := gcsstore.Config{Bucket: "b", CredentialsJSON: secret}
	azCfg := azurestore.Config{AccountName: "a", Container: "c", AccountKey: secret}

	gcs, err := gcsstore.New(
		t.Context(),
		&gcsstore.Config{Bucket: "b", Endpoint: loopback},
	)
	require.NoError(t, err)

	t.Cleanup(func() { require.NoError(t, gcs.Close(context.Background())) })

	azStore, err := azurestore.New(&azurestore.Config{
		AccountName: "a",
		Container:   "c",
		Endpoint:    "http://127.0.0.1:1/a",
		AccountKey:  storekit.NewSecret(azKey()),
	})
	require.NoError(t, err)

	t.Cleanup(azStore.CloseIdleConnections)

	values := map[string]any{
		"secret": secret, "secret pointer": &secret, "gcs config": gcsCfg, "gcs config pointer": &gcsCfg,
		"azure config": azCfg, "azure config pointer": &azCfg,
	}

	for name, value := range values {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var logged bytes.Buffer

			slog.New(slog.NewTextHandler(&logged, nil)).
				LogAttrs(t.Context(), slog.LevelInfo, "x", slog.Any("value", value))

			asJSON, jsonErr := json.Marshal(value, jsonkit.Wire(), nanoseconds())
			require.NoError(t, jsonErr)

			asYAML, yamlErr := yaml.Marshal(value)
			require.NoError(t, yamlErr)

			for _, out := range []string{
				fmt.Sprintf("%v", value), fmt.Sprintf("%+v", value), fmt.Sprintf("%#v", value), fmt.Sprintf("%s", value),
				string(asJSON), string(asYAML), logged.String(),
			} {
				assert.NotContains(t, out, cloudSecret())
			}
		})
	}

	assert.Equal(t, "GCSStore{b}", fmt.Sprintf("%+v", gcs))
	assert.Equal(t, "AzureBlobStore{c}", fmt.Sprintf("%#v", azStore))
}

func TestCloudStore_ContextEnds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build func(t *testing.T, handler http.Handler) objectstore.ObjectStore
		name  string
	}{{name: nameGCS, build: gcsStoreOnPrefix("")}, {name: nameAzure, build: azStoreOnPrefix("")}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := tt.build(t, storetest.Answer{Status: http.StatusOK})

			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			_, err := store.Get(ctx, objectstore.GetRequest{Key: keyYAML, Limit: 10})

			require.ErrorIs(t, err, context.Canceled)

			fetchErr, ok := errors.AsType[*objectstore.FetchError](err)
			require.True(t, ok)
			assert.True(t, fetchErr.Retryable)
		})
	}
}

// TestCloudStore_AmbientVariablesAreInert: variables of the libraries that name a token source, a proxy or an endpoint
// change nothing when the store was given its credentials or none. Nothing may reach the server a variable names. It
// sets environment variables, so it cannot run in parallel.
func TestCloudStore_AmbientVariablesAreInert(t *testing.T) {
	var elsewhere atomic.Int32

	other := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { elsewhere.Add(1) }))
	t.Cleanup(other.Close)

	external, err := json.Marshal(map[string]any{
		keyType:              "external_account",
		"audience":           "x",
		"subject_token_type": testsecret.Decode("dXJuOmlldGY6cGFyYW1zOm9hdXRoOnRva2VuLXR5cGU6and0"),
		"token_url":          other.URL + "/token",
		"credential_source":  map[string]string{"url": other.URL + "/subject"},
	}, jsonkit.Wire())
	require.NoError(t, err)

	file := filepath.Join(t.TempDir(), "adc.json")
	require.NoError(t, os.WriteFile(file, external, 0o600))

	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", file)

	for name, value := range map[string]string{
		"GOOGLE_APPLICATION_CREDENTIALS":    file,
		"GCE_METADATA_HOST":                 other.Listener.Addr().String(),
		"GOOGLE_API_USE_MTLS_ENDPOINT":      "always",
		"GOOGLE_API_USE_CLIENT_CERTIFICATE": "true",
		"STORAGE_EMULATOR_HOST_GRPC":        other.Listener.Addr().String(),
		"GOOGLE_CLOUD_DISABLE_DIRECT_PATH":  "true",
		"AZURE_AUTHORITY_HOST":              other.URL,
		"IDENTITY_ENDPOINT":                 other.URL,
		"IDENTITY_HEADER":                   "x",
		"MSI_ENDPOINT":                      other.URL,
		"IMDS_ENDPOINT":                     other.URL,
		"AZURE_FEDERATED_TOKEN_FILE":        file,
		"HTTP_PROXY":                        other.URL,
		"HTTPS_PROXY":                       other.URL,
	} {
		t.Setenv(name, value)
	}

	auth := make(chan string, 2)

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth <- r.Header.Get("Authorization")

		w.Header().Set(hdrGeneration, "3")
		w.Header().Set("ETag", tagOne)

		_, err2 := w.Write([]byte("ok"))
		assert.NoError(t, err2)
	})

	// a slice, not a map: every store is read in turn and its header is checked in the same step
	for _, row := range []struct {
		name  string
		store objectstore.ObjectStore
		// the Google store has no credentials with an endpoint and no key (empty); the Azure one signs with its shared key
		wantAuth string
	}{
		{nameGCS, gcsStoreOnPrefix("")(t, handler), ""},
		{nameAzure, azStoreOnPrefix("")(t, handler), "SharedKey"},
	} {
		obj, getErr := row.store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
		require.NoError(t, getErr, row.name)
		assert.Equal(t, "ok", string(obj.Bytes), row.name)

		got := <-auth
		if row.wantAuth == "" {
			assert.Empty(t, got, row.name)
		} else {
			assert.Contains(t, got, row.wantAuth, row.name)
		}
	}

	assert.Zero(t, elsewhere.Load())
}

// TestCloudStore_Requests: what the stores send, asserted on the wire.
func TestCloudStore_Requests(t *testing.T) {
	t.Parallel()

	type seen struct {
		path, query, ifNoneMatch string
		auth                     bool
	}

	record := func(out chan<- seen, status int, headers map[string]string) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			out <- seen{
				path: r.URL.EscapedPath(), query: r.URL.RawQuery, ifNoneMatch: r.Header.Get("If-None-Match"),
				auth: r.Header.Get("Authorization") != "",
			}

			storetest.Answer{Status: status, Headers: headers}.ServeHTTP(w, r)
		})
	}

	tests := []struct {
		name  string
		build func(t *testing.T, handler http.Handler) objectstore.ObjectStore
		req   objectstore.GetRequest
		head  map[string]string
		want  seen
	}{
		{
			name: "gcs prefix, escaped key and generation", build: gcsStoreOnPrefix("tenant"),
			req:  objectstore.GetRequest{Key: "a b/c?d.yaml", ETag: "5", VersionID: "9", Limit: 10},
			head: map[string]string{hdrGeneration: "9"},
			want: seen{
				path:  "/storage/v1/b/control/o/tenant%2Fa%20b%2Fc%3Fd.yaml",
				query: "alt=media&generation=9&ifGenerationNotMatch=5&prettyPrint=false&projection=full",
			},
		},
		{
			name: "azure prefix, escaped key and version", build: azStoreOnPrefix("tenant"),
			req:  objectstore.GetRequest{Key: "a b/c?d.yaml", ETag: `"0x5"`, VersionID: "v9", Limit: 10},
			head: map[string]string{"ETag": `"0x9"`},
			want: seen{
				path:        "/devaccount/control/tenant/a%20b/c%3Fd.yaml",
				query:       "versionid=v9",
				ifNoneMatch: `"0x5"`,
				auth:        true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out := make(chan seen, 1)
			_, err := tt.build(t, record(out, http.StatusOK, tt.head)).Get(context.Background(), tt.req)
			require.NoError(t, err)

			assert.Equal(t, tt.want, <-out)
		})
	}
}

func gcsStoreOnPrefix(prefix string) func(*testing.T, http.Handler) objectstore.ObjectStore {
	return func(t *testing.T, handler http.Handler) objectstore.ObjectStore {
		t.Helper()

		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)

		store, err := gcsstore.New(t.Context(), &gcsstore.Config{
			Bucket: gcsBucket, Prefix: prefix, Endpoint: srv.URL + "/storage/v1/",
		})
		require.NoError(t, err)
		t.Cleanup(func() { require.NoError(t, store.Close(context.Background())) })

		return store
	}
}

func azStoreOnPrefix(prefix string) func(*testing.T, http.Handler) objectstore.ObjectStore {
	return func(t *testing.T, handler http.Handler) objectstore.ObjectStore {
		t.Helper()

		srv := httptest.NewServer(handler)
		t.Cleanup(srv.Close)

		store, err := azurestore.New(&azurestore.Config{
			AccountName: azAccount, Container: azContainer, Prefix: prefix, Endpoint: srv.URL + "/" + azAccount,
			AccountKey: storekit.NewSecret(azKey()),
		})
		require.NoError(t, err)
		t.Cleanup(store.CloseIdleConnections)

		return store
	}
}

// TestCloudStore_NoAnswer: a connection that is cut before any answer is a failure that may pass, and the cause
// names no address.
func TestCloudStore_NoAnswer(t *testing.T) {
	t.Parallel()

	cut := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		hijacker, ok := w.(http.Hijacker)
		if !ok {
			return
		}

		conn, _, err := hijacker.Hijack()
		if err == nil {
			assert.NoError(t, conn.Close())
		}
	})

	tests := []struct {
		build func(t *testing.T, handler http.Handler) objectstore.ObjectStore
		name  string
	}{{name: nameGCS, build: gcsStoreOnPrefix("")}, {name: nameAzure, build: azStoreOnPrefix("")}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			obj, err := tt.build(t, cut).Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})

			storetest.AssertGet(t, &storetest.WantGet{Reason: objectstore.ReasonError, Retryable: true}, &obj, err)
			assert.NotContains(t, err.Error(), "127.0.0.1")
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

// TestHTTPStore_CloseIdleConnections: the real method of the store runs (it is not the no-op of NoLifecycle), so the
// server sees the idle connection of the pool close.
func TestHTTPStore_CloseIdleConnections(t *testing.T) {
	t.Parallel()

	srv, closed := connectionServer(t, storetest.Answer{Status: http.StatusOK, Body: "x"})

	store, err := httpstore.New(&httpstore.Config{BaseURL: srv.URL + "/", MaxRedirects: -1, Tracing: tracing.Providers{
		TracerProvider: nil,
		MeterProvider:  nil,
		Propagator:     nil,
	},
		DialContext:      nil,
		RoundTripper:     nil,
		Headers:          nil,
		Authorize:        nil,
		Reject:           nil,
		Now:              nil,
		ListingBody:      nil,
		Client:           nil,
		Accept:           "",
		Query:            "",
		DirectoryMedia:   "",
		RemainingHeaders: nil,
		KeySuffix:        "",
		RateLimitPrefix:  "",
		CABundlePEM:      nil,
		ConnectTimeout:   0,
		HeaderTimeout:    0,
		RequestTimeout:   0,
		MaxRetryAfter:    0,
		MinTLSVersion:    0,
		AllowCleartext:   false,
		RateLimitHeaders: false,
		KeyAsSegment:     false})
	require.NoError(t, err)

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)
	assert.Equal(t, "x", string(obj.Bytes))

	requireStillOpen(t, closed)

	store.CloseIdleConnections()

	requireClosed(t, closed)
}

// nanoseconds writes a [time.Duration] as a number of nanoseconds: v2 has no default form for it, and this test dumps
// configuration structs that hold durations to look for a secret in the JSON.
func nanoseconds() interface{ json.Options } {
	return json.WithMarshalers(json.MarshalToFunc(func(enc *jsontext.Encoder, d time.Duration) error {
		err := enc.WriteToken(jsontext.Int(int64(d)))
		if err != nil {
			return fmt.Errorf("writing the duration: %w", err)
		}

		return nil
	}))
}

func cloudSecret() string {
	return testsecret.Decode("UzNDUjNULVZBTFVFLTAxMjM0NTY3ODk=")
}
