package manifestreader_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const (
	cloudSecret   = "S3CR3T-VALUE-0123456789"
	msgNoBucket   = "the bucket or container is required"
	msgBadPrefix  = "the prefix is not a clean relative path"
	msgBadTimeout = "the request timeout is out of bounds"
)

func TestNewGCSStore(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		want string // the text of the error, empty for none
		cfg  manifestreader.GCSStoreConfig
	}{
		{name: "minimal", cfg: manifestreader.GCSStoreConfig{Bucket: "b", Endpoint: "http://127.0.0.1:1/storage/v1/"}},
		{
			name: "prefix with a slash",
			cfg:  manifestreader.GCSStoreConfig{Bucket: "b", Prefix: "a/b/", Endpoint: "http://localhost:1/"},
		},
		{
			name: "no bucket",
			cfg:  manifestreader.GCSStoreConfig{Endpoint: loopback},
			want: msgNoBucket,
		},
		{
			name: "blank bucket",
			cfg:  manifestreader.GCSStoreConfig{Bucket: " ", Endpoint: loopback},
			want: msgNoBucket,
		},
		{
			name: "prefix with a parent element",
			cfg:  manifestreader.GCSStoreConfig{Bucket: "b", Prefix: keyParentInside},
			want: msgBadPrefix,
		},
		{
			name: "prefix with a leading slash",
			cfg:  manifestreader.GCSStoreConfig{Bucket: "b", Prefix: "/a"},
			want: msgBadPrefix,
		},
		{
			name: "prefix with an empty element",
			cfg:  manifestreader.GCSStoreConfig{Bucket: "b", Prefix: keyUnclean},
			want: msgBadPrefix,
		},
		{
			name: "cleartext endpoint",
			cfg:  manifestreader.GCSStoreConfig{Bucket: "b", Endpoint: "http://storage.example.com/"},
			want: "cleartext http is allowed for a loopback host only",
		},
		{
			name: "endpoint with credentials",
			cfg:  manifestreader.GCSStoreConfig{Bucket: "b", Endpoint: "https://u:p@h.example/"},
			want: "the URL carries credentials",
		},
		{
			name: "endpoint with a query",
			cfg:  manifestreader.GCSStoreConfig{Bucket: "b", Endpoint: "https://h.example/?a=b"},
			want: "the URL has a query or a fragment",
		},
		{
			name: "negative timeout",
			cfg:  manifestreader.GCSStoreConfig{Bucket: "b", RequestTimeout: -time.Second},
			want: msgBadTimeout,
		},
		{
			name: "timeout over the bound",
			cfg: manifestreader.GCSStoreConfig{
				Bucket:         "b",
				RequestTimeout: manifestreader.MaxCloudRequestTimeout + time.Second,
			},
			want: msgBadTimeout,
		},
		{
			name: "credentials that are no key file",
			cfg: manifestreader.GCSStoreConfig{
				Bucket: "b", Endpoint: loopback, CredentialsJSON: manifestreader.NewSecret(cloudSecret),
			},
			want: "the credentials are not a service account key file",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store, err := manifestreader.NewGCSStore(t.Context(), &tt.cfg)
			if tt.want == "" {
				require.NoError(t, err)
				require.NoError(t, store.Close())

				return
			}

			require.ErrorIs(t, err, manifestreader.ErrInvalidConfig)
			assert.Contains(t, err.Error(), tt.want)
			assert.NotContains(t, err.Error(), cloudSecret)
		})
	}
}

func TestNewAzureBlobStore(t *testing.T) {
	t.Parallel()

	good := manifestreader.AzureBlobStoreConfig{
		AccountName: "a",
		Container:   "c",
		Endpoint:    "http://127.0.0.1:1/a",
		AccountKey:  manifestreader.NewSecret(azKey()),
	}

	tests := []struct {
		change func(*manifestreader.AzureBlobStoreConfig)
		name   string
		want   string
	}{
		{name: "minimal", change: func(*manifestreader.AzureBlobStoreConfig) {}},
		{
			name:   "no account",
			change: func(c *manifestreader.AzureBlobStoreConfig) { c.AccountName = "" },
			want:   "the account name is required",
		},
		{
			name:   "no container",
			change: func(c *manifestreader.AzureBlobStoreConfig) { c.Container = "" },
			want:   msgNoBucket,
		},
		{
			name:   "bad prefix",
			change: func(c *manifestreader.AzureBlobStoreConfig) { c.Prefix = "../x" },
			want:   msgBadPrefix,
		},
		{
			name:   "cleartext endpoint",
			change: func(c *manifestreader.AzureBlobStoreConfig) { c.Endpoint = "http://blob.example.com" },
			want:   "cleartext http is allowed for a loopback host only",
		},
		{
			name: "timeout over the bound",
			change: func(c *manifestreader.AzureBlobStoreConfig) {
				c.RequestTimeout = manifestreader.MaxCloudRequestTimeout + time.Second
			},
			want: msgBadTimeout,
		},
		{
			name: "an account key that is no base64",
			change: func(c *manifestreader.AzureBlobStoreConfig) {
				c.AccountKey = manifestreader.NewSecret(cloudSecret + "!")
			},
			want: "the account key is not valid",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := good
			tt.change(&cfg)

			store, err := manifestreader.NewAzureBlobStore(&cfg)
			if tt.want == "" {
				require.NoError(t, err)
				store.CloseIdleConnections()

				return
			}

			require.ErrorIs(t, err, manifestreader.ErrInvalidConfig)
			assert.Contains(t, err.Error(), tt.want)
			assert.NotContains(t, err.Error(), cloudSecret)
		})
	}
}

// TestCloudStore_NeverPrintsASecret: no way to print, encode or log the settings or the stores shows a credential.
func TestCloudStore_NeverPrintsASecret(t *testing.T) {
	t.Parallel()

	secret := manifestreader.NewSecret(cloudSecret)
	gcsCfg := manifestreader.GCSStoreConfig{Bucket: "b", CredentialsJSON: secret}
	azCfg := manifestreader.AzureBlobStoreConfig{AccountName: "a", Container: "c", AccountKey: secret}

	gcs, err := manifestreader.NewGCSStore(
		t.Context(),
		&manifestreader.GCSStoreConfig{Bucket: "b", Endpoint: loopback},
	)
	require.NoError(t, err)

	t.Cleanup(func() { _ = gcs.Close() })

	azStore, err := manifestreader.NewAzureBlobStore(&manifestreader.AzureBlobStoreConfig{
		AccountName: "a",
		Container:   "c",
		Endpoint:    "http://127.0.0.1:1/a",
		AccountKey:  manifestreader.NewSecret(azKey()),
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

			asJSON, jsonErr := json.Marshal(value)
			require.NoError(t, jsonErr)

			asYAML, yamlErr := yaml.Marshal(value)
			require.NoError(t, yamlErr)

			for _, out := range []string{
				fmt.Sprintf("%v", value), fmt.Sprintf("%+v", value), fmt.Sprintf("%#v", value), fmt.Sprintf("%s", value),
				string(asJSON), string(asYAML), logged.String(),
			} {
				assert.NotContains(t, out, cloudSecret)
			}
		})
	}

	assert.Equal(t, "GCSStore{b}", fmt.Sprintf("%+v", gcs))
	assert.Equal(t, "AzureBlobStore{c}", fmt.Sprintf("%#v", azStore))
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
	})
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
			_, _ = w.Write([]byte(`{"access_token":"the-token","token_type":"Bearer","expires_in":3600}`))

			return
		}

		auth <- r.Header.Get("Authorization")

		w.Header().Set(hdrGeneration, "3")
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(srv.Close)

	store, err := manifestreader.NewGCSStore(t.Context(), &manifestreader.GCSStoreConfig{
		Bucket: "b", Endpoint: srv.URL + "/storage/v1/",
		CredentialsJSON: manifestreader.NewSecret(serviceAccountKey(t, srv.URL+"/token")),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	obj, err := store.Get(t.Context(), manifestreader.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)

	assert.Equal(t, manifestreader.Object{ETag: "3", Bytes: []byte("ok")}, obj)
	assert.Equal(t, "Bearer the-token", <-auth)
}

func TestCloudStore_ContextEnds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		build func(t *testing.T, handler http.Handler) manifestreader.ObjectStore
		name  string
	}{{name: nameGCS, build: gcsStoreOnPrefix("")}, {name: nameAzure, build: azStoreOnPrefix("")}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := tt.build(t, answer{status: http.StatusOK})

			ctx, cancel := context.WithCancel(t.Context())
			cancel()

			_, err := store.Get(ctx, manifestreader.GetRequest{Key: keyYAML, Limit: 10})

			require.ErrorIs(t, err, context.Canceled)

			fetchErr, ok := errors.AsType[*manifestreader.FetchError](err)
			require.True(t, ok)
			assert.True(t, fetchErr.Retryable)
		})
	}
}
