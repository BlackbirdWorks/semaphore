package middleware_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/api/middleware"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// namedManager is a flag set manager that routes the keys of names to a flag set name.
type namedManager struct {
	*relaymock.Resolver

	names map[string]string
}

func (m *namedManager) FlagSetName(apiKey string) (string, error) {
	if name, ok := m.names[apiKey]; ok {
		return name, nil
	}

	return "", errNotFound
}

// queryValidKey is the query of a request that carries the valid key.

func TestStreamAuthorizer(t *testing.T) {
	t.Parallel()

	authenticated := func() relaymock.Keys {
		return relaymock.Keys{Evaluation: []string{"valid-api-key", uuidKey()}}
	}

	tests := []struct {
		manager       service.FlagSetResolver
		name          string
		query         string
		xAPIKey       string
		authorization string
		wantBody      string
		conf          relaymock.Keys
		wantStatus    int
		exposeError   bool
	}{
		{name: "valid apiKey", conf: authenticated(), query: queryValidKey(), wantStatus: http.StatusOK},
		{name: "UUID shaped apiKey", conf: authenticated(), query: "?apiKey=" + uuidKey(), wantStatus: http.StatusOK},
		{
			name:       "apiKey after other parameters",
			conf:       authenticated(),
			query:      "?a=1&b=%zz&apiKey=" + testsecret.Decode("dmFsaWQtYXBpLWtleQ=="),
			wantStatus: http.StatusOK,
		},
		{
			name: "first apiKey wins",
			conf: authenticated(),
			query: "?apiKey=nope" + "&apiKey=" + testsecret.Decode(
				"dmFsaWQtYXBpLWtleQ==",
			),
			wantStatus: http.StatusUnauthorized,
			wantBody:   messageUnauthorized + "\n",
		},
		{
			name: "64 KiB apiKey", conf: authenticated(), query: "?apiKey=" + strings.Repeat("k", 64<<10),
			wantStatus: http.StatusUnauthorized, wantBody: messageUnauthorized + "\n",
		},
		{
			name: "no apiKey", conf: authenticated(), query: "?other=1", wantStatus: http.StatusUnauthorized,
			wantBody: messageUnauthorized + "\n",
		},
		{
			name:       "invalid apiKey",
			conf:       authenticated(),
			query:      "?apiKey=nope",
			wantStatus: http.StatusUnauthorized,
			wantBody:   messageUnauthorized + "\n",
		},
		{
			name:        "invalid apiKey, debug",
			conf:        authenticated(),
			query:       "?apiKey=nope",
			exposeError: true,
			wantStatus:  http.StatusUnauthorized,
			wantBody:    `{"message":"Unauthorized","error":"Unauthorized"}` + "\n",
		},
		{
			name:       "X-API-Key header, no key in the URL",
			conf:       authenticated(),
			xAPIKey:    testsecret.Decode("dmFsaWQtYXBpLWtleQ=="),
			wantStatus: http.StatusOK,
		},
		{
			name:          "bearer token, no key in the URL",
			conf:          authenticated(),
			authorization: "Bearer " + testsecret.Decode("dmFsaWQtYXBpLWtleQ=="),
			wantStatus:    http.StatusOK,
		},
		{
			name:       "plain string key in the header",
			conf:       relaymock.Keys{Evaluation: []string{testsecret.Decode("cGxhaW4tc3RyaW5nLWtleQ==")}},
			xAPIKey:    testsecret.Decode("cGxhaW4tc3RyaW5nLWtleQ=="),
			wantStatus: http.StatusOK,
		},
		{
			name:       "the header wins over a valid key in the query",
			conf:       authenticated(),
			xAPIKey:    "nope",
			query:      queryValidKey(),
			wantStatus: http.StatusUnauthorized,
			wantBody:   messageUnauthorized + "\n",
		},
		{
			name:       "a malformed long X-API-Key falls back to a valid key in the query",
			conf:       authenticated(),
			xAPIKey:    strings.Repeat("x", 64) + "\tx",
			query:      queryValidKey(),
			wantStatus: http.StatusOK,
		},
		{
			name: "an Authorization header that is not a bearer token is ignored", conf: authenticated(),
			authorization: "Basic " + testsecret.Decode(
				"ZFhObGNqcHdZWE56",
			), query: queryValidKey(), wantStatus: http.StatusOK,
		},
		{
			name:       "invalid header key",
			conf:       authenticated(),
			xAPIKey:    "nope",
			wantStatus: http.StatusUnauthorized,
			wantBody:   messageUnauthorized + "\n",
		},
		{name: "authentication disabled", conf: relaymock.Keys{}, wantStatus: http.StatusOK},
		{
			name:  "flag set key",
			conf:  authenticated(),
			query: "?apiKey=k",
			manager: &namedManager{
				Resolver: &relaymock.Resolver{},
				names:    map[string]string{"k": "t"},
			},
			wantStatus: http.StatusOK,
		},
		{
			name: "unknown flag set key", conf: authenticated(), query: "?apiKey=k",
			manager: &namedManager{Resolver: &relaymock.Resolver{}}, wantStatus: http.StatusUnauthorized,
			wantBody: messageUnauthorized + "\n",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			authorize := middleware.StreamAuthorizer(
				service.NewAPIKeysFrom(tt.conf),
				tt.manager,
				tt.exposeError,
			)(
				newOK(),
			)
			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/stream"+tt.query, nil)

			if tt.xAPIKey != "" {
				req.Header.Set("X-Api-Key", tt.xAPIKey)
			}

			if tt.authorization != "" {
				req.Header.Set("Authorization", tt.authorization)
			}

			rec := serve(authorize, req)
			assert.Equal(t, tt.wantStatus, rec.Code)

			if tt.wantBody != "" {
				assert.Equal(t, tt.wantBody, rec.Body.String())
			}
		})
	}
}

// TestStreamAuthorizerObservesReload checks that the authorizer follows the keys of the configuration when they are
// replaced after it was built: a rotation (reload) takes effect on the next request.
func TestStreamAuthorizerObservesReload(t *testing.T) {
	t.Parallel()

	conf := relaymock.NewLiveKeys(relaymock.Keys{Evaluation: []string{"old-key"}})

	h := middleware.StreamAuthorizer(service.NewAPIKeysFrom(conf), nil, false)(newOK())
	status := func(key string) int {
		return serve(h, httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/stream?apiKey="+key, nil)).Code
	}

	assert.Equal(t, http.StatusOK, status("old-key"))
	assert.Equal(t, http.StatusUnauthorized, status("new-key"))

	conf.Replace(relaymock.Keys{Evaluation: []string{"new-key"}})

	assert.Equal(t, http.StatusUnauthorized, status("old-key"))
	assert.Equal(t, http.StatusOK, status("new-key"))

	// authentication switched off by the reload: every request is accepted.
	conf.Replace(relaymock.Keys{})

	assert.Equal(t, http.StatusOK, status("old-key"))
}

func queryValidKey() string {
	return "?apiKey=" + testsecret.Decode("dmFsaWQtYXBpLWtleQ==")
}
