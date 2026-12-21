package helper_test

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

const (
	queryQ  = "apiKey=q"
	bearerK = "Bearer k"
)

// isKeySpec is the specification of a candidate key (X-API-Key, a bearer token, a bare Authorization value), stated
// once: it is not empty after the optional whitespace of RFC 9110 (space, tab) is trimmed and holds no control
// character (below 0x20, or 0x7F). Anything else is no key. It is written here with its own loops, not with the
// parser's helpers.
func isKeySpec(candidate string) bool {
	start, end := 0, len(candidate)
	for start < end && (candidate[start] == ' ' || candidate[start] == '\t') {
		start++
	}

	for end > start && (candidate[end-1] == ' ' || candidate[end-1] == '\t') {
		end--
	}

	if start == end {
		return false
	}

	for _, c := range []byte(candidate) {
		if c < 0x20 || c == 0x7F {
			return false
		}
	}

	return true
}

// FuzzAPIKey holds the readers of the API key of a request (the headers and the query of a request from the internet,
// before any authentication) to the rule they document: no panic; X-API-Key wins when it is a key ([isKeySpec]);
// a bearer token (the scheme in any case) is the text after it; the stream key falls back to the apiKey parameter,
// only when no header gave a key, and never reads an Authorization header that is no bearer token.
func FuzzAPIKey(f *testing.F) {
	for _, seed := range [][3]string{
		{"", "", ""}, {"k", "", ""}, {"", bearerK, ""}, {"", "bearer  k ", ""}, {"", "BEARER k", ""}, {"", "Bearer ", ""},
		{"", bareBearer, ""}, {"", basicAbc, queryQ}, {"", "Bearer \t", queryQ}, {"x", "Bearer y", queryQ},
		{"", "plain", ""}, {"", "Bearer a b", ""}, {"", "Bearer\xff", ""}, {"", "Bear", ""}, {"", "", "apiKey=%zz"},
		{"", "", "apiKey=a&apiKey=b"}, {" ", "", ""}, {"", bearerK, queryQ},
		{"", "\v", ""}, {"", "\f", queryQ}, {"", "Bearer \v", queryQ}, {"", "a\tb", ""}, {"", "a\x7fb", ""},
		{"", "Bearer a" + "\tb", queryQ}, {"\v", bearerK, ""}, {"a\x01", "", ""}, {"", "k\u00e9", ""},
	} {
		f.Add(seed[0], seed[1], seed[2])
	}

	f.Fuzz(func(t *testing.T, xKey, authorization, query string) {
		for _, value := range []string{xKey, authorization} {
			if strings.ContainsAny(value, "\r\n\x00") || value != strings.Trim(value, " \t") {
				t.Skip() // not a header value that a server hands to a handler: it trims the blanks around it
			}
		}

		req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", http.NoBody)
		req.Header.Set(helper.XAPIKeyHeader, xKey)
		req.Header.Set(protocol.HeaderAuthorization, authorization)
		req.URL.RawQuery = query

		got := helper.APIKey(req)
		stream := helper.StreamAPIKey(req)

		wantKey, wantStream := specKeys(xKey, authorization, query)

		assert.Equal(t, wantKey, got, "the key of the request")
		assert.Equal(t, wantStream, stream, "the key of the stream")
	})
}

// specKeys is the specification of the two readers: the key of a request and the key of a stream request.
func specKeys(xKey, authorization, query string) (string, string) {
	if isKeySpec(xKey) {
		return xKey, xKey
	}

	if len(authorization) > len(protocol.BearerPrefix) &&
		strings.EqualFold(authorization[:len(protocol.BearerPrefix)], protocol.BearerPrefix) &&
		isKeySpec(authorization[len(protocol.BearerPrefix):]) {
		token := authorization[len(protocol.BearerPrefix):]

		return token, token
	}

	// a value without a scheme is the key of the request; a stream never reads it
	if isKeySpec(authorization) && !strings.Contains(authorization, " ") &&
		!strings.EqualFold(authorization, "Bearer") {
		return authorization, queryKey(query)
	}

	return "", queryKey(query)
}

func queryKey(query string) string {
	//nolint:errcheck // test helper parses controlled fixture input
	parsed, _ := url.ParseQuery(query)

	return parsed.Get("apiKey")
}
