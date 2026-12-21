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

const (
	keyMaxIdle   = "maxIdleConns"
	keyProxy     = "proxy"
	keyHandshake = "tlsHandshakeTimeout"
	keyHeader    = "responseHeaderTimeout"
	refusedText  = "refused: "
	root         = "client"
	wantRefused  = "client.proxy: invalid client setting: refused: the client section never changes where"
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

	got := optyaml.Settable(reflect.TypeFor[http.Transport](), httpsettings.Policy(typedSettings(), root))

	assert.Equal(t, []string{
		"DisableKeepAlives", "ExpectContinueTimeout", "ForceAttemptHTTP2", "IdleConnTimeout", "MaxConnsPerHost",
		"MaxIdleConns", "MaxIdleConnsPerHost", "ReadBufferSize", "WriteBufferSize",
	}, slices.Sorted(slices.Values(got)))

	// a connection with no typed wait is free to set both, within a range
	free := optyaml.Settable(reflect.TypeFor[http.Transport](), httpsettings.Policy(nil, root))
	assert.Contains(t, free, "TLSHandshakeTimeout")
	assert.Contains(t, free, "ResponseHeaderTimeout")
}

func TestApply(t *testing.T) {
	t.Parallel()

	tests := []struct {
		raw     map[string]any
		check   func(t *testing.T, got *http.Transport)
		name    string
		wantErr string
	}{
		{
			name: "pool and waits",
			raw: map[string]any{
				keyMaxIdle: 7, "MaxConnsPerHost": 3, "idleConnTimeout": "45s", "disableKeepAlives": true,
				"expectContinueTimeout": "2s", "forceAttemptHTTP2": false, "readBufferSize": 8192,
			},
			check: func(t *testing.T, got *http.Transport) {
				t.Helper()
				assert.Equal(t, 7, got.MaxIdleConns)
				assert.Equal(t, 3, got.MaxConnsPerHost)
				assert.Equal(t, 45*time.Second, got.IdleConnTimeout)
				assert.True(t, got.DisableKeepAlives)
				assert.Equal(t, 2*time.Second, got.ExpectContinueTimeout)
				assert.Equal(t, 8192, got.ReadBufferSize)
			},
		},
		{name: "no section", raw: nil, check: func(t *testing.T, got *http.Transport) {
			t.Helper()
			assert.Equal(t, 11, got.MaxIdleConns, "untouched")
		}},
		{name: "proxy", raw: map[string]any{keyProxy: "x"}, wantErr: wantRefused},
		{
			name:    "proxy header",
			raw:     map[string]any{"proxyConnectHeader": map[string]any{"A": []any{"b"}}},
			wantErr: "refused: the client section never changes where",
		},
		{name: "tls", raw: map[string]any{"tlsClientConfig": map[string]any{}}, wantErr: "refused: use tls"},
		{
			name:    "dial",
			raw:     map[string]any{"dialContext": "x"},
			wantErr: "refused: the dialer carries the address checks",
		},
		{name: "next proto", raw: map[string]any{"tlsNextProto": map[string]any{}}, wantErr: "refused: use tls"},
		{name: "protocols", raw: map[string]any{"protocols": map[string]any{}}, wantErr: "refused: fixed by the relay"},
		{name: "http2", raw: map[string]any{"http2": map[string]any{}}, wantErr: "refused: its sizes are not bounded"},
		{
			name:    "compression",
			raw:     map[string]any{"disableCompression": false},
			wantErr: "the checksums of the objects",
		},
		{name: "header bytes", raw: map[string]any{"maxResponseHeaderBytes": 5}, wantErr: "a size limit of the relay"},
		{name: "typed handshake", raw: map[string]any{keyHandshake: "1s"}, wantErr: "use timeouts.connect"},
		{
			name:    "typed header",
			raw:     map[string]any{keyHeader: "1s"},
			wantErr: "use timeouts.responseHeader",
		},
		{
			name:    "unknown",
			raw:     map[string]any{"maxIdleConn": 1},
			wantErr: "unknown key; the nearest names are maxIdleConns",
		},
		{
			name:    "too many",
			raw:     map[string]any{"maxConnsPerHost": 100000},
			wantErr: "expected an integer from 0 to 1024",
		},
		{name: "negative", raw: map[string]any{keyMaxIdle: -1}, wantErr: "expected an integer from 0 to 1024"},
		{
			name:    "idle too long",
			raw:     map[string]any{"idleConnTimeout": "48h"},
			wantErr: "expected a duration from 0s to 24h0m0s",
		},
		{
			name:    "wrong type",
			raw:     map[string]any{keyMaxIdle: "3"},
			wantErr: "client.maxIdleConns: invalid client setting: expected an integer",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := &http.Transport{MaxIdleConns: 11}
			err := httpsettings.Apply(got, tt.raw, typedSettings(), root)

			if tt.wantErr != "" {
				require.ErrorIs(t, err, optyaml.ErrSetting)
				assert.Contains(t, err.Error(), tt.wantErr)
				assert.Equal(t, 11, got.MaxIdleConns, "all or nothing")

				return
			}

			require.NoError(t, err)
			tt.check(t, got)
		})
	}
}

// The path of the messages starts with the root of the section.
func TestApply_Root(t *testing.T) {
	t.Parallel()

	err := httpsettings.Apply(&http.Transport{}, map[string]any{keyProxy: "x"}, nil, "client.http")

	require.ErrorIs(t, err, optyaml.ErrSetting)
	assert.Contains(t, err.Error(), "client.http.proxy: invalid client setting: "+refusedText)
}

// A library upgrade that adds a field with a credential-like name fails here until the field is classified.
func TestPolicy_ClassifiesEveryCredentialField(t *testing.T) {
	t.Parallel()

	unclassified, stale := optyaml.Unclassified(
		reflect.TypeFor[http.Transport](), httpsettings.Policy(typedSettings(), root),
	)

	assert.Empty(t, unclassified, "classify these fields of http.Transport")
	assert.Empty(t, stale, "these entries name no field of http.Transport any more")
}

// No number the section accepts breaks a transport: every numeric key is bounded, and a request is served with the
// smallest and the largest value of every range.
func TestPolicy_BoundsAreSafe(t *testing.T) {
	t.Parallel()

	policy := httpsettings.Policy(typedSettings(), root)

	unbounded, stale := optyaml.Unbounded(reflect.TypeFor[http.Transport](), policy)
	assert.Empty(t, unbounded, "give these numeric fields a range in Policy")
	assert.Empty(t, stale, "these ranges name no numeric field")

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		//nolint:errcheck // best-effort write in test handler or fake
		_, _ = w.Write([]byte("ok"))
	}))
	t.Cleanup(server.Close)

	for _, path := range slices.Sorted(maps.Keys(policy.Bounds)) {
		bound := policy.Bounds[path]

		for name, value := range map[string]int64{"minimum": bound.Min, "maximum": bound.Max} {
			t.Run(path+" "+name, func(t *testing.T) {
				t.Parallel()

				var given any = value

				field, _ := reflect.TypeFor[http.Transport]().FieldByName(path)
				if field.Type == reflect.TypeFor[time.Duration]() {
					given = time.Duration(value).String()
				}

				got := &http.Transport{}
				require.NoError(t, httpsettings.Apply(got, map[string]any{path: given}, typedSettings(), root))
				t.Cleanup(got.CloseIdleConnections)

				req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, server.URL, http.NoBody)
				require.NoError(t, err)

				resp, err := (&http.Client{Transport: got, Timeout: 10 * time.Second}).Do(req)
				require.NoError(t, err)

				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)
				require.NoError(t, resp.Body.Close())
				assert.Equal(t, "ok", string(body), strconv.Itoa(resp.StatusCode))
			})
		}
	}
}

// Check gives the error of Apply, and none for a good section.
func TestCheck(t *testing.T) {
	t.Parallel()

	require.NoError(t, httpsettings.Check(map[string]any{keyMaxIdle: 2}, nil, root))
	require.ErrorIs(t, httpsettings.Check(map[string]any{keyProxy: "x"}, nil, root), optyaml.ErrSetting)
}

// Without a typed setting for them, tlsHandshakeTimeout and responseHeaderTimeout take 0s like every other wait of the
// section: the transport then sets no limit on that wait. A value over a minute is refused.
func TestApply_UntypedWaits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		raw     map[string]any
		check   func(t *testing.T, got *http.Transport)
		name    string
		wantErr string
	}{
		{
			name: "handshake off", raw: map[string]any{keyHandshake: "0s"},
			check: func(t *testing.T, got *http.Transport) {
				t.Helper()
				assert.Zero(t, got.TLSHandshakeTimeout)
			},
		},
		{
			name: "response header off", raw: map[string]any{keyHeader: "0s"},
			check: func(t *testing.T, got *http.Transport) {
				t.Helper()
				assert.Zero(t, got.ResponseHeaderTimeout)
			},
		},
		{
			name: "handshake 5s", raw: map[string]any{keyHandshake: "5s"},
			check: func(t *testing.T, got *http.Transport) {
				t.Helper()
				assert.Equal(t, 5*time.Second, got.TLSHandshakeTimeout)
			},
		},
		{
			name: "response header too long", raw: map[string]any{keyHeader: "2m"},
			wantErr: "expected a duration from 0s to 1m0s",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := &http.Transport{TLSHandshakeTimeout: time.Second, ResponseHeaderTimeout: time.Second}
			err := httpsettings.Apply(got, tt.raw, nil, root)

			if tt.wantErr != "" {
				require.ErrorIs(t, err, optyaml.ErrSetting)
				assert.Contains(t, err.Error(), tt.wantErr)

				return
			}

			require.NoError(t, err)
			tt.check(t, got)
		})
	}
}
