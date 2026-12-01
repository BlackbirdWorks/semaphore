package gcsstore_test

import (
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/json"
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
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
			cfg:  gcsstore.Config{Bucket: "b", Endpoint: "https://u:p@h.example/"},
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
				Bucket: "b", Endpoint: loopback, CredentialsJSON: storekit.NewSecret(cloudSecret),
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
				require.NoError(t, store.Close())

				return
			}

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			assert.Contains(t, err.Error(), tt.want)
			assert.NotContains(t, err.Error(), cloudSecret)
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

	store, err := gcsstore.New(t.Context(), &gcsstore.Config{
		Bucket: "b", Endpoint: srv.URL + "/storage/v1/",
		CredentialsJSON: storekit.NewSecret(serviceAccountKey(t, srv.URL+"/token")),
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = store.Close() })

	obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 10})
	require.NoError(t, err)

	assert.Equal(t, objectstore.Object{ETag: "3", Bytes: []byte("ok")}, obj)
	assert.Equal(t, "Bearer the-token", <-auth)
}
