package helper_test

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	// basicAbc is the Authorization value of a proxy that adds its own credential.
	basicAbc    = "Basic abc"
	bareBearer  = "Bearer"
	nameNothing = "nothing"
	headerKey   = "header-key"
)

func TestAPIKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name           string
		xAPIKey        string
		authorization  string
		expectedAPIKey string
	}{
		{
			name: "X-API-Key header takes precedence", xAPIKey: testsecret.Decode("eC1hcGkta2V5LXZhbHVl"),
			authorization: "Bearer " + testsecret.Decode(
				"YXV0aC1oZWFkZXItdmFsdWU=",
			), expectedAPIKey: testsecret.Decode("eC1hcGkta2V5LXZhbHVl"),
		},
		{
			name:           "X-API-Key header only",
			xAPIKey:        testsecret.Decode("eC1hcGkta2V5LW9ubHk="),
			expectedAPIKey: testsecret.Decode("eC1hcGkta2V5LW9ubHk="),
		},
		{
			name:           "Bearer " + testsecret.Decode("dG9rZW4="),
			authorization:  "Bearer " + testsecret.Decode("bXktYXBpLWtleS0xMjM="),
			expectedAPIKey: testsecret.Decode("bXktYXBpLWtleS0xMjM="),
		},
		{
			name:           "Bearer token with leading spaces is another key, the authentication refuses it as well",
			authorization:  "Bearer   " + testsecret.Decode("bXktYXBpLWtleS13aXRoLXNwYWNlcw=="),
			expectedAPIKey: "  " + testsecret.Decode("bXktYXBpLWtleS13aXRoLXNwYWNlcw=="),
		},
		{name: "bearer prefix is case-insensitive", authorization: "bEaReR key", expectedAPIKey: fixtures.MetadataKey},
		{
			name:           "raw Authorization value",
			authorization:  testsecret.Decode("cmF3LWtleQ=="),
			expectedAPIKey: testsecret.Decode("cmF3LWtleQ=="),
		},
		{name: nameNothing, expectedAPIKey: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			if tt.xAPIKey != "" {
				req.Header.Set(helper.XAPIKeyHeader, tt.xAPIKey)
			}

			if tt.authorization != "" {
				req.Header.Set(protocol.HeaderAuthorization, tt.authorization)
			}

			assert.Equal(t, tt.expectedAPIKey, helper.APIKey(req))
		})
	}
}

func TestStreamAPIKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name          string
		url           string
		xAPIKey       string
		authorization string
		wantKey       string
	}{
		{name: "X-API-Key header", url: "/", xAPIKey: headerKey, wantKey: headerKey},
		{
			name:          "bearer " + testsecret.Decode("dG9rZW4="),
			url:           "/",
			authorization: bearerHeader(),
			wantKey:       "bearer-key",
		},
		{
			name:    "plain string key in the query",
			url:     "/?apiKey=" + testsecret.Decode("cGxhaW4ta2V5"),
			wantKey: testsecret.Decode("cGxhaW4ta2V5"),
		},
		{
			name: "X-API-Key wins over the bearer token and the query", url: queryKeyURL(),
			xAPIKey: headerKey, authorization: bearerHeader(), wantKey: headerKey,
		},
		{
			name: "the bearer token wins over the query", url: queryKeyURL(),
			authorization: bearerHeader(), wantKey: "bearer-key",
		},
		{
			name: "a non bearer Authorization header is ignored", url: queryKeyURL(),
			authorization: "Basic " + testsecret.Decode("ZFhObGNqcHdZWE56"), wantKey: testsecret.Decode("cXVlcnkta2V5"),
		},
		{
			name:          "an empty bearer token falls back to the query",
			url:           queryKeyURL(),
			authorization: "Bearer  ",
			wantKey:       testsecret.Decode("cXVlcnkta2V5"),
		},
		{name: nameNothing, url: "/", wantKey: ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.url, nil)
			if tt.xAPIKey != "" {
				req.Header.Set(helper.XAPIKeyHeader, tt.xAPIKey)
			}

			if tt.authorization != "" {
				req.Header.Set(protocol.HeaderAuthorization, tt.authorization)
			}

			assert.Equal(t, tt.wantKey, helper.StreamAPIKey(req))
		})
	}
}

func TestFlagSet(t *testing.T) {
	t.Parallel()

	flagset := relaymock.Engine{Client: &semaphore.Client{}}

	tests := []struct {
		manager     *relaymock.Resolver
		wantFlagSet service.FlagSet
		name        string
		wantMessage string
		wantCode    int
	}{
		{
			name:        "nil manager",
			wantCode:    http.StatusInternalServerError,
			wantMessage: "flagset manager is not initialized",
		},
		{
			name: "unknown key", manager: &relaymock.Resolver{Err: errNotFound},
			wantCode: http.StatusBadRequest, wantMessage: "error while getting flagset: not found",
		},
		{
			name:        "known key",
			manager:     &relaymock.Resolver{Set: flagset},
			wantFlagSet: flagset,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				got service.FlagSet
				err *helper.HTTPError
			)
			if tt.manager == nil {
				got, err = helper.FlagSet(nil, fixtures.MetadataKey)
			} else {
				got, err = helper.FlagSet(tt.manager, fixtures.MetadataKey)
			}

			assert.Equal(t, tt.wantFlagSet, got)

			if tt.wantCode == 0 {
				require.Nil(t, err)

				return
			}

			require.NotNil(t, err)
			assert.Equal(t, tt.wantCode, err.Code)
			assert.Equal(t, tt.wantMessage, err.Message)
		})
	}
}

func bearerHeader() string {
	return "Bearer " + testsecret.Decode("YmVhcmVyLWtleQ==")
}

func queryKeyURL() string {
	return "/?apiKey=" + testsecret.Decode("cXVlcnkta2V5")
}

// A request that arrives with the name of the key header in lower case (or in any case) reaches the handler with the
// canonical name, so the key is read: the server canonicalises the names of the lines it reads.
func TestAPIKey_RawLowerCaseLineOnTheWire(t *testing.T) {
	t.Parallel()

	got := make(chan string, 1)
	srv := httptest.NewServer(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) {
		got <- helper.APIKey(r)
	}))

	t.Cleanup(srv.Close)

	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", srv.Listener.Addr().String())
	require.NoError(t, err)

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = conn.Close() })

	_, err = io.WriteString(conn, "GET / HTTP/1.1\r\nHost: x\r\nx-api-key: raw-line-key\r\nConnection: close\r\n\r\n")
	require.NoError(t, err)

	assert.Equal(t, "raw-line-key", <-got)
}

// ParseAPIKey is the one rule of every reader of the key: the header values that a proxy or a client adds around the
// key do not hide it and are never taken for it.
func TestParseAPIKey(t *testing.T) {
	t.Parallel()

	plain := testsecret.Decode("cGxhaW4ta2V5LTAwMDE=")
	other := testsecret.Decode("YWRtaW4ta2V5LTAwMDE=")

	tests := []struct {
		name          string
		xAPIKey       string
		wantKey       string
		authorization []string
		wantSource    helper.KeySource
	}{
		{name: nameNothing, wantSource: helper.KeyNone},
		{name: "X-API-Key wins", xAPIKey: plain, authorization: []string{"Bearer " + other},
			wantKey: plain, wantSource: helper.KeyFromXAPIKey},
		{name: "plain string key as a bearer token", authorization: []string{"Bearer " + plain},
			wantKey: plain, wantSource: helper.KeyFromBearer},
		{name: "scheme in any case", authorization: []string{"bEaReR " + plain},
			wantKey: plain, wantSource: helper.KeyFromBearer},
		{name: "empty value in front of a bearer token", authorization: []string{"", "Bearer " + other},
			wantKey: other, wantSource: helper.KeyFromBearer},
		{name: "proxy Basic in front of a bearer token", authorization: []string{basicAbc, "Bearer " + plain},
			wantKey: plain, wantSource: helper.KeyFromBearer},
		{name: "proxy Basic alone is no key", authorization: []string{basicAbc}, wantSource: helper.KeyNone},
		{name: "the bare word Bearer is no key", authorization: []string{bareBearer}, wantSource: helper.KeyNone},
		{name: "blank bearer token is no key", authorization: []string{"Bearer   "}, wantSource: helper.KeyNone},
		{name: "plain string key without a scheme", authorization: []string{plain},
			wantKey: plain, wantSource: helper.KeyFromBare},
		{name: "a bearer token wins over a bare value in front", authorization: []string{plain, "Bearer " + other},
			wantKey: other, wantSource: helper.KeyFromBearer},
		{name: "a vertical tab is no key", authorization: []string{"\v"}, wantSource: helper.KeyNone},
		{name: "a form feed is no key", authorization: []string{"\f"}, wantSource: helper.KeyNone},
		{name: "a bearer token of a vertical tab is no key", authorization: []string{"Bearer \v"},
			wantSource: helper.KeyNone},
		{name: "a bearer token with an inner tab is no key", authorization: []string{"Bearer a" + "\tb"},
			wantSource: helper.KeyNone},
		{name: "a bare key with an inner tab is no key", authorization: []string{"a\tb"}, wantSource: helper.KeyNone},
		{name: "a bare key with 0x7F is no key", authorization: []string{"a\x7fb"}, wantSource: helper.KeyNone},
		{name: "X-API-Key with a control character is no key, a bearer token is read", xAPIKey: "a\x01",
			authorization: []string{"Bearer " + plain}, wantKey: plain, wantSource: helper.KeyFromBearer},
		{name: "blank X-API-Key is no key", xAPIKey: " ", authorization: []string{"Bearer " + plain},
			wantKey: plain, wantSource: helper.KeyFromBearer},
		{name: "a key with a non-ASCII letter is a key", authorization: []string{"k\u00e9"},
			wantKey: "k\u00e9", wantSource: helper.KeyFromBare},
		{name: "Basic in front of a bare value", authorization: []string{basicAbc, plain},
			wantKey: plain, wantSource: helper.KeyFromBare},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			key, source := helper.ParseAPIKey(tt.xAPIKey, tt.authorization)

			assert.Equal(t, tt.wantKey, key)
			assert.Equal(t, tt.wantSource, source)
		})
	}
}

func TestHasBearerPrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		value string
		want  bool
	}{
		{name: "empty"},
		{name: "scheme only without space", value: bareBearer},
		{name: "scheme and space without token", value: "Bearer "},
		{name: "canonical prefix", value: "Bearer x", want: true},
		{name: "mixed case prefix", value: "bEaReR x", want: true},
		{name: "lower case prefix", value: "bearer x", want: true},
		{name: "wrong scheme", value: "Basic abc"},
		{name: "wrong separator", value: "Bearer\tx"},
		{name: "nul separator", value: "Bearer\x00x"},
		{name: "non-letter byte does not fold to letter", value: "\x02eader x"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, helper.HasBearerPrefix(tt.value))
		})
	}
}

func TestIsKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		candidate string
		want      bool
	}{
		{name: "empty"},
		{name: "spaces only", candidate: "   "},
		{name: "tab only", candidate: "\t"},
		{name: "control byte below space", candidate: "abc\x1fdef"},
		{name: "del byte", candidate: "abc\x7fdef"},
		{name: "simple key", candidate: "abc", want: true},
		{name: "key with surrounding spaces", candidate: " abc ", want: true},
		{name: "key with non-ASCII letter", candidate: "k\u00e9", want: true},
		{name: "length 7 spaces only", candidate: strings.Repeat(" ", 7)},
		{name: "length 8 spaces only", candidate: strings.Repeat(" ", 8)},
		{name: "length 31 spaces only", candidate: strings.Repeat(" ", 31)},
		{name: "length 32 spaces only", candidate: strings.Repeat(" ", 32)},
		{name: "length 33 spaces only", candidate: strings.Repeat(" ", 33)},
		{name: "length 64 spaces only", candidate: strings.Repeat(" ", 64)},
		{name: "length 65536 spaces only", candidate: strings.Repeat(" ", 65536)},
		{name: "length 7 printable", candidate: "abcdefg", want: true},
		{name: "length 8 printable", candidate: "abcdefgh", want: true},
		{name: "length 31 printable", candidate: strings.Repeat("a", 31), want: true},
		{name: "length 32 printable", candidate: strings.Repeat("a", 32), want: true},
		{name: "length 33 printable", candidate: strings.Repeat("a", 33), want: true},
		{name: "length 64 printable", candidate: strings.Repeat("a", 64), want: true},
		{name: "length 65536 printable", candidate: strings.Repeat("k", 65536), want: true},
		{name: "single non-space at start of 32 spaces", candidate: "x" + strings.Repeat(" ", 31), want: true},
		{name: "single non-space at end of 32 spaces", candidate: strings.Repeat(" ", 31) + "x", want: true},
		{name: "single non-space at start of 64 spaces", candidate: "x" + strings.Repeat(" ", 63), want: true},
		{name: "single non-space at end of 64 spaces", candidate: strings.Repeat(" ", 63) + "x", want: true},
		{name: "single non-space at end of 33 spaces", candidate: strings.Repeat(" ", 32) + "x", want: true},
		{name: "single non-space in 8-byte tail after 32 spaces", candidate: strings.Repeat(" ", 39) + "x", want: true},
		{name: "nul at lane 0 of 8 bytes", candidate: "\x00" + strings.Repeat(" ", 7)},
		{name: "nul at lane 7 of 8 bytes", candidate: strings.Repeat(" ", 7) + "\x00"},
		{name: "tab at lane 0 of 8 bytes", candidate: "\t" + strings.Repeat("a", 7)},
		{name: "tab at lane 7 of 8 bytes", candidate: strings.Repeat("a", 7) + "\t"},
		{name: "0x1f borrow neighbor in 8 bytes", candidate: "\x1f" + strings.Repeat(" ", 7)},
		{name: "0x1f at lane 7 of 8 bytes", candidate: strings.Repeat(" ", 7) + "\x1f"},
		{name: "0x7f carry neighbor in 8 bytes", candidate: "\x7f" + strings.Repeat("~", 7)},
		{name: "0x7f at lane 7 of 8 bytes", candidate: strings.Repeat("~", 7) + "\x7f"},
		{name: "nul at lane 0 of 32 bytes", candidate: "\x00" + strings.Repeat("a", 31)},
		{name: "tab at lane 31 of 32 bytes", candidate: strings.Repeat("a", 31) + "\t"},
		{name: "0x1f at lane 15 of 32 bytes", candidate: strings.Repeat("a", 15) + "\x1f" + strings.Repeat("a", 16)},
		{name: "0x7f at lane 24 of 32 bytes", candidate: strings.Repeat("~", 24) + "\x7f" + strings.Repeat("~", 7)},
		{name: "0x7f at end of 65536 bytes", candidate: strings.Repeat("k", 65535) + "\x7f"},
		{name: "0x80 alone in 8-byte chunk", candidate: "\x80" + strings.Repeat(" ", 7), want: true},
		{
			name:      "0x80 surrounded by spaces in 32-byte chunk",
			candidate: strings.Repeat(" ", 16) + "\x80" + strings.Repeat(" ", 15),
			want:      true,
		},
		{name: "non-ASCII letter in 8-byte chunk", candidate: "abcde\u00e9f", want: true},
		{
			name:      "non-ASCII letter in 32-byte chunk",
			candidate: strings.Repeat(" ", 10) + "\u00e9" + strings.Repeat(" ", 20),
			want:      true,
		},
		{
			name:      "non-ASCII paired with control in 32-byte chunk",
			candidate: strings.Repeat(" ", 5) + "\u00e9" + strings.Repeat(" ", 10) + "\t" + strings.Repeat(" ", 14),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, helper.IsKey(tt.candidate))
		})
	}
}
