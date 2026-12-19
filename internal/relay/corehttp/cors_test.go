package corehttp_test

import (
	"bufio"
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const browserOrigin = "https://app.example"

// preflight is the request that a browser sends before a cross-origin call with a JSON body and an API key.
func preflight(origin, method, headers string) http.Header {
	header := http.Header{}
	header.Set("Origin", origin)
	header.Set("Access-Control-Request-Method", method)
	header.Set("Access-Control-Request-Headers", headers)

	return header
}

// A browser calls the evaluation routes from any origin: the preflight and the call carry the grant, the answers of
// every kind (200, 304, 401) carry Vary: Origin and nosniff, and the answers of a stream still stream.
func TestCORS_BrowserCallsOfTheRoutes(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	_, first, _ := do(t, http.MethodPost, rig.url+pathOFREPBulk, plainBody, keyHeader(tenantKey))
	tag := first.Get("ETag")
	require.NotEmpty(t, tag)

	withTag := keyHeader(tenantKey)
	withTag.Set("If-None-Match", tag)

	tests := []struct {
		headers    http.Header
		name       string
		path       string
		body       string
		wantStatus int
	}{
		{name: "evaluate one", path: pathOFREPOne + "bool-flag", body: plainBody, headers: keyHeader(tenantKey),
			wantStatus: http.StatusOK},
		{name: "evaluate bulk", path: pathOFREPBulk, body: plainBody, headers: keyHeader(tenantKey),
			wantStatus: http.StatusOK},
		{name: "evaluate bulk not modified", path: pathOFREPBulk, body: plainBody, headers: withTag,
			wantStatus: http.StatusNotModified},
		{name: "evaluate with a wrong key", path: pathOFREPOne + "bool-flag", body: plainBody,
			headers: keyHeader("wrong-key"), wantStatus: http.StatusUnauthorized},
		{name: "evaluate with a bad body", path: pathOFREPOne + "bool-flag", body: "{", headers: keyHeader(tenantKey),
			wantStatus: http.StatusBadRequest},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code, header, _ := do(t, http.MethodOptions, rig.url+tt.path, "",
				preflight(browserOrigin, http.MethodPost, "content-type,x-api-key,if-none-match"))
			assert.Equal(t, http.StatusNoContent, code, "the preflight")
			assert.Equal(t, "*", header.Get("Access-Control-Allow-Origin"))
			assert.Equal(t, "GET, HEAD, PUT, PATCH, POST, DELETE", header.Get("Access-Control-Allow-Methods"))
			assert.Equal(t, "content-type,x-api-key,if-none-match", header.Get("Access-Control-Allow-Headers"))
			assert.Empty(t, header.Get("Access-Control-Max-Age"), "browsers are not told to cache the preflight")
			assert.Empty(t, header.Get("Access-Control-Allow-Credentials"))

			headers := tt.headers.Clone()
			headers.Set("Origin", browserOrigin)

			code, header, _ = do(t, http.MethodPost, rig.url+tt.path, tt.body, headers)
			assert.Equal(t, tt.wantStatus, code)
			assert.Equal(t, "*", header.Get("Access-Control-Allow-Origin"), "the grant is on every answer")
			assert.Contains(
				t,
				strings.Join(header.Values("Vary"), ", "),
				"Origin",
				"a cache keeps one answer per origin",
			)
			assert.Equal(t, "nosniff", header.Get("X-Content-Type-Options"))
		})
	}
}

// A request without an Origin gets no grant, and the answer still varies on it.
func TestCORS_NoOriginNoGrant(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	code, header, _ := do(t, http.MethodPost, rig.url+pathOFREPBulk, plainBody, keyHeader(tenantKey))
	assert.Equal(t, http.StatusOK, code)
	assert.Empty(t, header.Get("Access-Control-Allow-Origin"))
	assert.Contains(t, strings.Join(header.Values("Vary"), ", "), "Origin")
}

// The preflight is refused, with no grant and no body, when it asks for more than the library accepts: more than 64
// header names, a name that is not a token. (The relay allows any origin, any header and the methods of its API.)
func TestCORS_RefusedPreflight(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	names := make([]string, 65)
	for i := range names {
		names[i] = "x-h" + strconv.Itoa(i)
	}

	tests := []struct {
		name    string
		method  string
		headers string
	}{
		{name: "more than 64 header names", method: http.MethodPost, headers: strings.Join(names, ",")},
		{name: "a header name that is not a token", method: http.MethodPost, headers: "x-a b"},
		{name: "a method of no API", method: "TRACE", headers: "content-type"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			code, header, body := do(t, http.MethodOptions, rig.url+pathOFREPBulk, "",
				preflight(browserOrigin, tt.method, tt.headers))
			assert.Equal(t, http.StatusForbidden, code)
			assert.Empty(t, body)
			assert.Empty(t, header.Get("Access-Control-Allow-Origin"))
			assert.Empty(t, header.Get("Access-Control-Allow-Methods"))
			assert.Empty(t, header.Get("Access-Control-Allow-Headers"))
			assert.Contains(t, strings.Join(header.Values("Vary"), ", "), "Origin")
		})
	}
}

// A browser opens the stream of changes from another origin: the answer carries the grant and streams, and the
// websocket handshake with an Origin header still upgrades.
func TestCORS_Streams(t *testing.T) {
	t.Parallel()

	rig := newV2(t)

	t.Run("sse", func(t *testing.T) {
		t.Parallel()

		code, header, _ := do(t, http.MethodOptions, rig.url+"/stream/v1/sse/flag/change", "",
			preflight(browserOrigin, http.MethodGet, "x-api-key,last-event-id"))
		assert.Equal(t, http.StatusNoContent, code)
		assert.Equal(t, "*", header.Get("Access-Control-Allow-Origin"))

		ctx, cancel := context.WithTimeout(t.Context(), waitBound)
		defer cancel()

		req, err := http.NewRequestWithContext(ctx, http.MethodGet,
			rig.url+"/stream/v1/sse/flag/change?apiKey="+tenantKey, http.NoBody)
		require.NoError(t, err)

		req.Header.Set("Origin", browserOrigin)

		resp, err := testclient.New(t).Do(req)
		require.NoError(t, err)

		assert.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, "*", resp.Header.Get("Access-Control-Allow-Origin"))
		assert.Contains(t, strings.Join(resp.Header.Values("Vary"), ", "), "Origin")
		assert.True(t, bufio.NewScanner(resp.Body).Scan(), "the stream flushes its first line")
		cancel()
		require.NoError(t, resp.Body.Close())
	})

	t.Run("websocket", func(t *testing.T) {
		t.Parallel()

		target := "ws" + strings.TrimPrefix(rig.url, "http") + "/stream/v1/ws/flag/change?apiKey=" + tenantKey
		header := http.Header{"Origin": {rig.url}}

		conn, resp, err := (&websocket.Dialer{}).DialContext(t.Context(), target, header)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		require.NoError(t, conn.Close())
		assert.Equal(t, http.StatusSwitchingProtocols, resp.StatusCode)
	})
}
