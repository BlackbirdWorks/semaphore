package httpsettings_test

import (
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"reflect"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/httpsettings"
	"github.com/blackbirdworks/semaphore/pkgs/optyaml"
)

// typedSettings are the keys that the connection has a setting of its own for.
func typedSettings() map[string]string {
	return map[string]string{
		"TLSHandshakeTimeout":   "use timeouts.connect",
		"ResponseHeaderTimeout": "use timeouts.responseHeader",
	}
}

func TestPolicy_SettableKeys(t *testing.T) {
	t.Parallel()

	got := optyaml.Settable(reflect.TypeFor[http.Transport](), httpsettings.Policy(typedSettings(), "client"))

	assert.Equal(t, []string{
		"DisableKeepAlives", "ExpectContinueTimeout", "ForceAttemptHTTP2", "IdleConnTimeout", "MaxConnsPerHost",
		"MaxIdleConns", "MaxIdleConnsPerHost", "ReadBufferSize", "WriteBufferSize",
	}, slices.Sorted(slices.Values(got)))
}

func TestApply(t *testing.T) {
	t.Parallel()

	tests := []struct {
		raw     map[string]any
		check   func(t *testing.T, tr *http.Transport)
		name    string
		wantErr string
	}{
		{
			name: "pool and waits",
			raw: map[string]any{
				"maxIdleConns": 7, "MaxConnsPerHost": 3, "idleConnTimeout": "45s", "disableKeepAlives": true,
				"expectContinueTimeout": "2s", "forceAttemptHTTP2": false, "readBufferSize": 8192,
			},
			check: func(t *testing.T, tr *http.Transport) {
				t.Helper()
				assert.Equal(t, 7, tr.MaxIdleConns)
				assert.Equal(t, 3, tr.MaxConnsPerHost)
				assert.Equal(t, 45*time.Second, tr.IdleConnTimeout)
				assert.True(t, tr.DisableKeepAlives)
				assert.Equal(t, 2*time.Second, tr.ExpectContinueTimeout)
				assert.Equal(t, 8192, tr.ReadBufferSize)
			},
		},
		{name: "none", raw: nil, check: func(t *testing.T, tr *http.Transport) {
			t.Helper()
			assert.Equal(t, 11, tr.MaxIdleConns, "untouched")
		}},
		{name: "proxy", raw: map[string]any{"proxy": "x"}, wantErr: "client.proxy: invalid client setting: refused: the client section never changes where"},
		{name: "proxy header", raw: map[string]any{"proxyConnectHeader": map[string]any{"A": []any{"b"}}}, wantErr: "refused: the client section never changes where"},
		{name: "tls", raw: map[string]any{"tlsClientConfig": map[string]any{}}, wantErr: "refused: use tls"},
		{name: "dial", raw: map[string]any{"dialContext": "x"}, wantErr: "refused: the dialer carries the address checks"},
		{name: "next proto", raw: map[string]any{"tlsNextProto": map[string]any{}}, wantErr: "refused: use tls"},
		{name: "protocols", raw: map[string]any{"protocols": map[string]any{}}, wantErr: "refused: fixed by the relay"},
		{name: "http2", raw: map[string]any{"http2": map[string]any{}}, wantErr: "refused: its sizes are not bounded"},
		{name: "compression", raw: map[string]any{"disableCompression": false}, wantErr: "the checksums of the objects"},
		{name: "header bytes", raw: map[string]any{"maxResponseHeaderBytes": 5}, wantErr: "a size limit of the relay"},
		{name: "typed handshake", raw: map[string]any{"tlsHandshakeTimeout": "1s"}, wantErr: "refused: use timeouts.connect"},
		{name: "typed header", raw: map[string]any{"responseHeaderTimeout": "1s"}, wantErr: "refused: use timeouts.responseHeader"},
		{name: "unknown", raw: map[string]any{"maxIdleConn": 1}, wantErr: "unknown key; the nearest names are maxIdleConns"},
		{name: "too many", raw: map[string]any{"maxConnsPerHost": 100000}, wantErr: "expected an integer from 0 to 1024"},
		{name: "negative", raw: map[string]any{"maxIdleConns": -1}, wantErr: "expected an integer from 0 to 1024"},
		{name: "idle too long", raw: map[string]any{"idleConnTimeout": "48h"}, wantErr: "expected a duration from 0s to 24h0m0s"},
		{name: "wrong type", raw: map[string]any{"maxIdleConns": "3"}, wantErr: "client.maxIdleConns: invalid client setting: expected an integer"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			tr := &http.Transport{MaxIdleConns: 11}
			err := httpsettings.Apply(tr, tt.raw, typedSettings(), "client")

			if tt.wantErr != "" {
				require.ErrorIs(t, err, optyaml.ErrSetting)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Equal(t, 11, tr.MaxIdleConns, "all or nothing")

				return
			}

			require.NoError(t, err)
			tt.check(t, tr)
		})
	}
}

// A library upgrade that adds a field with a credential-like name fails here until the field is classified.
func TestPolicy_ClassifiesEveryCredentialField(t *testing.T) {
	t.Parallel()

	unclassified, stale := optyaml.Unclassified(reflect.TypeFor[http.Transport](), httpsettings.Policy(typedSettings(), "client"))

	assert.Empty(t, unclassified, "classify these fields of http.Transport")
	assert.Empty(t, stale, "these entries name no field of http.Transport any more")
}

// No number the section accepts breaks a transport: every numeric key is bounded, and a request is served with the
// smallest and the largest value of every range.
func TestPolicy_BoundsAreSafe(t *testing.T) {
	t.Parallel()

	policy := httpsettings.Policy(typedSettings(), "client")

	unbounded, stale := optyaml.Unbounded(reflect.TypeFor[http.Transport](), policy)
	assert.Empty(t, unbounded, "give these numeric fields a range in Policy")
	assert.Empty(t, stale, "these ranges name no numeric field")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(server.Close)

	for _, path := range slices.Sorted(maps.Keys(policy.Bounds)) {
		bound := policy.Bounds[path]

		for name, value := range map[string]int64{"minimum": bound.Min, "maximum": bound.Max} {
			t.Run(path+" "+name, func(t *testing.T) {
				t.Parallel()

				text := strconv.FormatInt(value, 10)
				if field, _ := reflect.TypeFor[http.Transport]().FieldByName(path); field.Type == reflect.TypeFor[time.Duration]() {
					text = time.Duration(value).String()
				}

				var raw any = value
				if text != strconv.FormatInt(value, 10) {
					raw = text
				}

				tr := &http.Transport{}
				require.NoError(t, httpsettings.Apply(tr, map[string]any{path: raw}, typedSettings(), "client"))

				client := &http.Client{Transport: tr, Timeout: 10 * time.Second}
				t.Cleanup(tr.CloseIdleConnections)

				resp, err := client.Get(server.URL)
				require.NoError(t, err)

				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				assert.Equal(t, "ok", string(body))
			})
		}
	}
}
