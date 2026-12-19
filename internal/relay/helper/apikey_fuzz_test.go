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

const queryQ = "apiKey=q"

// FuzzAPIKey holds the readers of the API key of a request (the headers and the query of a request from the internet,
// before any authentication) to the rule they document: no panic; X-API-Key wins when it is not empty; a bearer
// token (the scheme in any case) is the text after it; the stream key falls back to the apiKey parameter, only when
// no header gave a key, and never reads an Authorization header that is no bearer token.
func FuzzAPIKey(f *testing.F) {
	for _, seed := range [][3]string{
		{"", "", ""}, {"k", "", ""}, {"", "Bearer k", ""}, {"", "bearer  k ", ""}, {"", "BEARER k", ""}, {"", "Bearer ", ""},
		{"", "Bearer", ""}, {"", basicAbc, queryQ}, {"", "Bearer \t", queryQ}, {"x", "Bearer y", queryQ},
		{"", "plain", ""}, {"", "Bearer a b", ""}, {"", "Bearer\xff", ""}, {"", "Bear", ""}, {"", "", "apiKey=%zz"},
		{"", "", "apiKey=a&apiKey=b"}, {" ", "", ""}, {"", "Bearer k", queryQ},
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

		bearer := len(authorization) > len(protocol.BearerPrefix) &&
			strings.EqualFold(authorization[:len(protocol.BearerPrefix)], protocol.BearerPrefix) &&
			strings.TrimSpace(authorization[len(protocol.BearerPrefix):]) != ""
		bare := authorization != "" && !strings.ContainsAny(authorization, " \t") &&
			!strings.EqualFold(authorization, "Bearer")

		switch {
		case xKey != "":
			assert.Equal(t, xKey, got)
			assert.Equal(t, xKey, stream)
		case bearer:
			token := authorization[len(protocol.BearerPrefix):]
			assert.Equal(t, token, got)
			assert.Equal(t, token, stream)
		case bare:
			assert.Equal(t, authorization, got, "an Authorization value without a scheme is the key")
			assert.Equal(t, queryKey(query), stream, "the stream key is not the apiKey parameter")
		default:
			assert.Empty(t, got, "an Authorization value with another scheme is never the key")
			assert.Equal(t, queryKey(query), stream, "the stream key is not the apiKey parameter")
		}
	})
}

func queryKey(query string) string {
	parsed, _ := url.ParseQuery(query)

	return parsed.Get("apiKey")
}
