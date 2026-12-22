package api_test

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// A reload that removes the key between the key check and the handler makes the request a request with an unknown
// key: the answer is the refusal that the key check sends for a wrong key (401, the same body and content type), not
// a 400 that names the lookup.
func TestRoutes_KeyRemovedByAReloadBetweenTheCheckAndTheHandlerIsRefused(t *testing.T) {
	t.Parallel()

	apiKey := testsecret.Decode("dGVuYW50LWtleQ==")

	routes := []struct {
		name   string
		method string
		path   string
		body   string
		ops    bool
	}{
		{name: "the flag change", method: http.MethodGet, path: v1FlagChange},
		{name: "the flag configuration", method: http.MethodPost, path: v1FlagConfiguration, body: `{}`},
		{name: "the manifest", method: http.MethodGet, path: openfeatureV0Manifest, ops: true},
	}

	credentials := []struct {
		set        func(req *http.Request, key string)
		name       string
		wantRefuse string
	}{
		{
			name: "x-api-key", set: func(req *http.Request, key string) { req.Header.Set("X-Api-Key", key) },
			wantRefuse: `{"message":"Unauthorized"}`,
		},
		{
			name: "bearer",
			set: func(req *http.Request, key string) {
				req.Header.Set(protocol.HeaderAuthorization, "Bearer "+key)
			},
			wantRefuse: `{"message":"authenticating the API key: code=401, message=invalid key"}`,
		},
	}

	for _, route := range routes {
		for _, cred := range credentials {
			t.Run(route.name+"/"+cred.name, func(t *testing.T) {
				t.Parallel()

				flags := relaymock.NewNamed(t, relaymock.Named{
					Name:    "reloaded",
					APIKeys: []string{apiKey},
					Config:  relaymock.FileConfig(fixtures.FlagConfigYAMLParentPath),
				})

				// the reload removes the key between the lookup of the key check and the one of the handler
				var lookups atomic.Int64

				flags.WithLookupHook(func(string) error {
					if lookups.Add(1) > 1 {
						return service.ErrFlagSetNotFound
					}

					return nil
				})

				conf := testConfig(t)
				conf.keys = relaymock.Keys{Evaluation: []string{apiKey}}
				conf.flags = flags

				baseURL := startFixtureServer(t, conf)
				if route.ops {
					baseURL = conf.opsURL
				}

				req, err := http.NewRequestWithContext(
					t.Context(), route.method, baseURL+route.path, strings.NewReader(route.body),
				)
				require.NoError(t, err)

				req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
				cred.set(req, apiKey)

				resp, err := testclient.New(t).Do(req)
				require.NoError(t, err)

				//nolint:errcheck // best-effort cleanup in defer
				defer func() { _ = resp.Body.Close() }()

				body, err := io.ReadAll(resp.Body)
				require.NoError(t, err)

				assert.Equal(t, http.StatusUnauthorized, resp.StatusCode)
				assert.JSONEq(t, cred.wantRefuse, string(body))
				assert.Contains(t, resp.Header.Get(protocol.HeaderContentType), protocol.MIMEApplicationJSON)
				assert.NotContains(t, string(body), "flagset")
				assert.EqualValues(t, 2, lookups.Load())
			})
		}
	}
}
