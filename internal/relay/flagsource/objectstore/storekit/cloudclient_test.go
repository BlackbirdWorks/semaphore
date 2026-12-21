package storekit_test

import (
	"context"
	"crypto/tls"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/azurestore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/gcsstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storetest"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

const keyProxy = "proxy"

func TestNewCloudTransportWith(t *testing.T) {
	t.Parallel()

	const secure = "https://x.example.com"

	tests := []struct {
		client    map[string]any
		check     func(t *testing.T, got *http.Transport)
		name      string
		endpoint  string
		wantErr   string
		wantProxy bool
	}{
		{
			name: "https with a section", endpoint: secure, wantProxy: true,
			client: map[string]any{
				"maxIdleConns":          3,
				"tlsHandshakeTimeout":   "2s",
				"responseHeaderTimeout": "4s",
				"disableKeepAlives":     true,
			},
			check: func(t *testing.T, got *http.Transport) {
				t.Helper()
				assert.Equal(t, 3, got.MaxIdleConns)
				assert.Equal(t, 2*time.Second, got.TLSHandshakeTimeout)
				assert.Equal(t, 4*time.Second, got.ResponseHeaderTimeout)
				assert.True(t, got.DisableKeepAlives)
			},
		},
		{
			name: "no section, today's transport", endpoint: secure, wantProxy: true,
			check: func(t *testing.T, got *http.Transport) {
				t.Helper()
				assert.Equal(t, storekit.MaxIdle, got.MaxIdleConns)
				assert.Equal(t, storekit.MaxIdle, got.MaxIdleConnsPerHost)
				assert.Equal(t, storekit.IdleTimeout, got.IdleConnTimeout)
				assert.Equal(t, storekit.DefaultHTTPConnectTimeout, got.TLSHandshakeTimeout)
				assert.Equal(t, storekit.DefaultHTTPHeaderTimeout, got.ResponseHeaderTimeout)
				assert.Equal(t, 0, got.MaxConnsPerHost)
				assert.True(t, got.ForceAttemptHTTP2)
				assert.False(t, got.DisableKeepAlives)
			},
		},
		{name: "loopback http, no proxy", endpoint: "http://127.0.0.1:9", client: map[string]any{"maxConnsPerHost": 2}},
		{
			name: "proxy", endpoint: secure, client: map[string]any{keyProxy: "x"},
			wantErr: "client.proxy: invalid client setting: refused",
		},
		{
			name: "tls", endpoint: secure, client: map[string]any{"tlsClientConfig": map[string]any{}},
			wantErr: "refused: use tls",
		},
		{
			name: "dial", endpoint: secure, client: map[string]any{"dialContext": "x"},
			wantErr: "refused: the dialer carries",
		},
		{
			name: "header bytes", endpoint: secure, client: map[string]any{"maxResponseHeaderBytes": 1},
			wantErr: "a size limit of the relay",
		},
		{
			name: "range", endpoint: secure, client: map[string]any{"responseHeaderTimeout": "1h"},
			wantErr: "expected a duration from 0s to 1m0s",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := storekit.NewCloudTransportWith(tt.endpoint, tt.client)

			if tt.wantErr != "" {
				require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
				require.ErrorIs(t, err, optyaml.ErrSetting)
				require.ErrorContains(t, err, tt.wantErr)
				assert.Nil(t, got)

				return
			}

			require.NoError(t, err)

			// the guards of the transport are what they were
			assert.Equal(t, tt.wantProxy, got.Proxy != nil, "the proxy rule follows the endpoint only")
			assert.NotNil(t, got.DialContext)
			assert.Equal(t, uint16(tls.VersionTLS12), got.TLSClientConfig.MinVersion)
			assert.Equal(t, int64(storekit.MaxHeaderBytes), got.MaxResponseHeaderBytes)

			if tt.check != nil {
				tt.check(t, got)
			}
		})
	}
}

// With a section in force a cloud store still refuses a redirect to another host, and a section that the policy refuses
// stops the store when it is made.
func TestCloudStore_ClientSection(t *testing.T) {
	t.Parallel()

	builds := map[string]func(*testing.T, http.Handler, map[string]any) (objectstore.ObjectStore, error){
		nameGCS: func(t *testing.T, handler http.Handler, client map[string]any) (objectstore.ObjectStore, error) {
			t.Helper()

			srv := httptest.NewServer(handler)
			t.Cleanup(srv.Close)

			store, err := gcsstore.New(t.Context(), &gcsstore.Config{
				Bucket: gcsBucket, Endpoint: srv.URL + "/storage/v1/", Client: client,
			})
			if err != nil {
				return nil, fmt.Errorf("gcs: %w", err)
			}

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = store.Close(context.Background()) })

			return store, nil
		},
		nameAzure: func(t *testing.T, handler http.Handler, client map[string]any) (objectstore.ObjectStore, error) {
			t.Helper()

			srv := httptest.NewServer(handler)
			t.Cleanup(srv.Close)

			store, err := azurestore.New(&azurestore.Config{
				AccountName: azAccount, Container: azContainer, Endpoint: srv.URL + "/" + azAccount,
				AccountKey: storekit.NewSecret(azKey()), Client: client,
			})
			if err != nil {
				return nil, fmt.Errorf("azure: %w", err)
			}

			t.Cleanup(store.CloseIdleConnections)

			return store, nil
		},
	}

	for name, build := range builds {
		t.Run(name+" refused", func(t *testing.T) {
			t.Parallel()

			_, err := build(t, http.NotFoundHandler(), map[string]any{keyProxy: "http://p.example"})

			require.ErrorIs(t, err, objectstore.ErrInvalidConfig)
			require.ErrorIs(t, err, optyaml.ErrSetting)
		})

		t.Run(name+" redirect", func(t *testing.T) {
			t.Parallel()

			var hits atomic.Int32

			other := siblingHost(t, &hits)
			store, err := build(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, other+"/elsewhere", http.StatusTemporaryRedirect)
			}), map[string]any{"maxIdleConns": 2, "idleConnTimeout": "30s", "forceAttemptHTTP2": false})
			require.NoError(t, err)

			obj, err := store.Get(t.Context(), objectstore.GetRequest{Key: keyYAML, Limit: 100})

			storetest.AssertGet(t, &storetest.WantGet{Reason: objectstore.ReasonDenied}, &obj, err)
			assert.Zero(t, hits.Load(), "the other host saw a request")
		})
	}
}
