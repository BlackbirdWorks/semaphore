package manifestreader_test

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/manifestreader"
)

const (
	// markerValue is in the value of a header, markerPath in the base path and in the key of every request.
	markerValue = "MARK-VALUE-1f3c9a"
	markerPath  = "MARK-PATH-7be2d4"
	verbPlus    = "%+v"
	verbSharp   = "%#v"
)

// TestHTTPStore_ErrorsHoldNoSecret drives every error path of the store with a header value and a path that carry a
// marker. Decision: the header value never appears, in any text; the path (the base path and the key) does not appear
// either, because every error drops the request address (the S3 and file stores name the key in their reader
// messages, but the store errors of the http store carry no address, which is the stricter rule).
func TestHTTPStore_ErrorsHoldNoSecret(t *testing.T) {
	t.Parallel()

	secret := map[string]string{headerAuth: "Bearer " + markerValue, redirectKeyHeader: markerValue}
	path := "/" + markerPath

	tests := []struct {
		// setup returns the base URL and adjusts the setting
		setup   func(t *testing.T, cfg *manifestreader.HTTPStoreConfig) string
		name    string
		key     string
		limit   int64
		wantErr bool
	}{
		{
			name: "a name that does not resolve",
			setup: func(_ *testing.T, cfg *manifestreader.HTTPStoreConfig) string {
				cfg.AllowCleartext = true

				return "http://no-such-host.invalid" + path
			},
		},
		{
			name: "a refused connection",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				srv, _ := startHTTP(t, serveBody(bodyPayload))
				srv.Close()

				return srv.URL + path
			},
		},
		{
			name: "a certificate the client does not trust",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				return startTLS(t, serveBody(bodyPayload), nil).URL + path
			},
		},
		{
			name: "a handshake that never ends",
			setup: func(t *testing.T, cfg *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				cfg.ConnectTimeout = shortWait

				return "https://" + holdingListener(t) + path
			},
		},
		{
			name: "a redirect to another host",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				srv, _ := startHTTP(t, redirectTo("http://localhost:1"+path+"/x"))

				return srv.URL + path
			},
		},
		{
			name: "a redirect that adds credentials",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					http.Redirect(w, r, "http://u:"+markerValue+"@"+r.Host+path+"/x", http.StatusFound)
				}))

				return srv.URL + path
			},
		},
		{
			name: "a status the store does not map",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					http.Error(w, "teapot", http.StatusTeapot)
				}))

				return srv.URL + path
			},
		},
		{
			name: "a refusal by the server",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					http.Error(w, "no", http.StatusForbidden)
				}))

				return srv.URL + path
			},
		},
		{
			name: "a server error",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Retry-After", "1")
					http.Error(w, "down", http.StatusServiceUnavailable)
				}))

				return srv.URL + path
			},
		},
		{
			name: "a body above the limit",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				srv, _ := startHTTP(t, serveBody(strings.Repeat("x", 100)))

				return srv.URL + path
			},
			limit: 10,
		},
		{
			name: "a body that is not delimited",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				return rawServer(t, "HTTP/1.0 200 OK\r\n\r\nabc") + path
			},
		},
		{
			name: "a content encoding",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.Header().Set("Content-Encoding", "gzip")
					_, _ = w.Write([]byte(bodyPayload))
				}))

				return srv.URL + path
			},
		},
		{
			name: "a key that is refused",
			setup: func(t *testing.T, _ *manifestreader.HTTPStoreConfig) string {
				t.Helper()

				srv, _ := startHTTP(t, serveBody(bodyPayload))

				return srv.URL + path
			},
			key: "../" + markerPath,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg := &manifestreader.HTTPStoreConfig{Headers: secret, MaxRedirects: -1}
			cfg.BaseURL = tt.setup(t, cfg)

			store, err := manifestreader.NewHTTPStore(cfg)
			require.NoError(t, err)
			t.Cleanup(store.CloseIdleConnections)

			key := tt.key
			if key == "" {
				key = markerPath + "/a"
			}

			limit := tt.limit
			if limit == 0 {
				limit = httpLimit
			}

			_, err = store.Get(t.Context(), manifestreader.GetRequest{Key: key, Limit: limit})
			require.Error(t, err)

			var logged bytes.Buffer

			slog.New(slog.NewJSONHandler(&logged, nil)).LogAttrs(
				t.Context(), slog.LevelWarn, "get failed", slog.Any("err", err), slog.Any("store", store),
			)

			var loggedCfg bytes.Buffer

			slog.New(slog.NewJSONHandler(&loggedCfg, nil)).LogAttrs(
				t.Context(), slog.LevelInfo, "setting", slog.Any("cfg", cfg),
			)

			encoded, jsonErr := json.Marshal(cfg.Headers)
			require.NoError(t, jsonErr)

			for name, out := range map[string]string{
				"Error":   err.Error(),
				verbPlus:  fmt.Sprintf(verbPlus, err),
				verbSharp: fmt.Sprintf(verbSharp, err),
				"joined":  fmt.Errorf("wrapped: %w", err).Error(),
				"slog":    logged.String(),
			} {
				assert.NotContains(t, out, markerValue, name)
				assert.NotContains(t, out, markerPath, name)
			}

			// the setting and the store print the base URL they were given (the operator's own text), never a value
			for name, out := range map[string]string{
				"store":   fmt.Sprintf("%v "+verbPlus+" %s", store, store, store),
				"cfg":     fmt.Sprintf("%v "+verbPlus+" "+verbSharp, cfg.Headers, *cfg, cfg.Headers),
				"json":    string(encoded),
				"slogcfg": loggedCfg.String(),
			} {
				assert.NotContains(t, out, markerValue, name)
			}
		})
	}
}

// TestHTTPStore_RefusedHeaderHoldsNoValue: a header the store refuses is named, and its value is not.
func TestHTTPStore_RefusedHeaderHoldsNoValue(t *testing.T) {
	t.Parallel()

	for name, headers := range map[string]map[string]string{
		"a control character in the value": {headerAuth: "Bearer " + markerValue + "\r\nX-Evil: 1"},
		"a value for a reserved header":    {"Host": markerValue},
		"two spellings of one name":        {"x-api-key": markerValue, "X-Api-Key": markerValue},
		"a name that is not a token":       {"Bad Name": markerValue},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			_, err := manifestreader.NewHTTPStore(&manifestreader.HTTPStoreConfig{
				BaseURL: "https://example.test/" + markerPath, Headers: headers,
			})

			require.ErrorIs(t, err, manifestreader.ErrHTTPHeader)

			for _, out := range []string{err.Error(), fmt.Sprintf(verbPlus, err), fmt.Sprintf(verbSharp, err)} {
				assert.NotContains(t, out, markerValue)
			}
		})
	}
}

// TestReader_ErrorsOfAnHTTPStoreHoldNoSecret: the reader, which logs and reports the failure of a poll, shows neither
// the header value nor the path of the request in its log or in its status.
func TestReader_ErrorsOfAnHTTPStoreHoldNoSecret(t *testing.T) {
	t.Parallel()

	srv, _ := startHTTP(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "down", http.StatusServiceUnavailable)
	}))
	store := storeOn(t, srv.URL+"/"+markerPath, func(cfg *manifestreader.HTTPStoreConfig) {
		cfg.Headers = map[string]string{headerAuth: "Bearer " + markerValue}
	})

	var logged bytes.Buffer

	logger := slog.New(slog.NewJSONHandler(&logged, &slog.HandlerOptions{Level: slog.LevelDebug}))
	rdr := launchRig(t, store, &manifestreader.Config{DisableJitter: true}, manifestreader.WithLogger(logger))
	rdr.settle()
	rdr.stop()

	status, err := json.Marshal(rdr.reader.Status())
	require.NoError(t, err)

	assert.NotEmpty(t, logged.String(), "the failed poll is logged")

	for name, out := range map[string]string{
		"log": logged.String(), "status": string(status), verbPlus: fmt.Sprintf("%+v", rdr.reader.Status()),
	} {
		assert.NotContains(t, out, markerValue, name)
		assert.NotContains(t, out, markerPath, name)
	}
}
