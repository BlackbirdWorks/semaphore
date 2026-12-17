package helper_test

import (
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testdata/mock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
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
			name:           "Bearer token with leading/trailing spaces",
			authorization:  "Bearer   " + testsecret.Decode("bXktYXBpLWtleS13aXRoLXNwYWNlcw==") + "  ",
			expectedAPIKey: testsecret.Decode("bXktYXBpLWtleS13aXRoLXNwYWNlcw=="),
		},
		{name: "bearer prefix is case-insensitive", authorization: "bEaReR key", expectedAPIKey: fixtures.MetadataKey},
		{
			name:           "raw Authorization value",
			authorization:  testsecret.Decode("cmF3LWtleQ=="),
			expectedAPIKey: testsecret.Decode("cmF3LWtleQ=="),
		},
		{name: "nothing", expectedAPIKey: ""},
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

const (
	headerKey = "header-key"
)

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
		{name: "nothing", url: "/", wantKey: ""},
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

	flagset := mock.Engine{Client: &semaphore.Client{}}

	tests := []struct {
		manager     *mock.Resolver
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
			name: "unknown key", manager: &mock.Resolver{Err: errNotFound},
			wantCode: http.StatusBadRequest, wantMessage: "error while getting flagset: not found",
		},
		{
			name:        "known key",
			manager:     &mock.Resolver{Set: flagset},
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

// APIKey reads the canonical header names from the map directly: for every shape of the headers it gives what the
// reader that looks the names up with [http.Header.Get] gives.
func TestAPIKey_SameAsHeaderGet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		header http.Header
		name   string
	}{
		{name: "none", header: http.Header{}},
		{name: "raw lower-case name is not found", header: http.Header{"x-api-key": {"k"}}},
		{
			name:   "raw lower-case authorization",
			header: http.Header{"authorization": {testsecret.Decode("QmVhcmVyIGxvd2Vy")}},
		},
		{name: "several values, first wins", header: http.Header{helper.XAPIKeyHeader: {"first", "second"}}},
		{name: "empty first value falls through", header: http.Header{
			helper.XAPIKeyHeader: {"", "second"}, protocol.HeaderAuthorization: {"Bearer b"},
		}},
		{name: "empty value", header: http.Header{helper.XAPIKeyHeader: {""}}},
		{name: "empty list", header: http.Header{helper.XAPIKeyHeader: {}, protocol.HeaderAuthorization: {}}},
		{name: "several authorization values", header: http.Header{protocol.HeaderAuthorization: {"Bearer a", "b"}}},
		{name: "bearer and nothing", header: http.Header{protocol.HeaderAuthorization: {"Bearer "}}},
		{name: "mixed-case bearer", header: http.Header{protocol.HeaderAuthorization: {"bEARer  tok  "}}},
		{name: "short authorization", header: http.Header{protocol.HeaderAuthorization: {"Bear"}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			req.Header = tt.header

			assert.Equal(t, helper.APIKeyFromHeaders(req.Header.Get), helper.APIKey(req))
		})
	}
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

	t.Cleanup(func() { _ = conn.Close() })

	_, err = io.WriteString(conn, "GET / HTTP/1.1\r\nHost: x\r\nx-api-key: raw-line-key\r\nConnection: close\r\n\r\n")
	require.NoError(t, err)

	assert.Equal(t, "raw-line-key", <-got)
}
