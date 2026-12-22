package api_test

import (
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// TestConditionalRoutes_AnswerNotModifiedOnlyWithAValidKey checks the routes that answer 304: the flag change and the
// flag configuration. A request that holds the tag of the answer is answered 304 with a valid key, and refused with
// no tag at all with a wrong key or none: the key is checked before the tag is.
func TestConditionalRoutes_AnswerNotModifiedOnlyWithAValidKey(t *testing.T) {
	t.Parallel()

	conf := testConfig(t)
	conf.keys = relaymock.Keys{Evaluation: []string{fixtureEvalKey}, Admin: []string{fixtureAdminKey}}
	baseURL := startFixtureServer(t, conf)

	routes := []struct {
		name   string
		method string
		path   string
		body   string
	}{
		{name: "change route", method: http.MethodGet, path: v1FlagChange},
		{name: "configuration route", method: http.MethodPost, path: v1FlagConfiguration, body: `{}`},
	}

	keys := []struct {
		name       string
		apiKey     string
		wantStatus int
	}{
		{name: "valid key", apiKey: fixtureEvalKey, wantStatus: http.StatusNotModified},
		{name: "wrong key", apiKey: "zzz", wantStatus: http.StatusUnauthorized},
		{name: "no key", apiKey: "", wantStatus: http.StatusUnauthorized},
	}

	for _, route := range routes {
		for _, cred := range keys {
			t.Run(route.name+"/"+cred.name, func(t *testing.T) {
				t.Parallel()

				send := func(apiKey, ifNoneMatch string) *http.Response {
					req, err := http.NewRequestWithContext(
						t.Context(), route.method, baseURL+route.path, strings.NewReader(route.body),
					)
					require.NoError(t, err)

					req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)

					if apiKey != "" {
						req.Header.Set("X-Api-Key", apiKey)
					}

					if ifNoneMatch != "" {
						req.Header.Set(protocol.HeaderIfNoneMatch, ifNoneMatch)
					}

					resp, err := testclient.New(t).Do(req)
					require.NoError(t, err)

					return resp
				}

				first := send(fixtureEvalKey, "")
				//nolint:errcheck // drains response body for connection reuse in test
				_, _ = io.Copy(io.Discard, first.Body)
				//nolint:errcheck // best-effort cleanup in test teardown
				_ = first.Body.Close()

				tag := first.Header.Get(protocol.HeaderETag)
				require.Equal(t, http.StatusOK, first.StatusCode)
				require.NotEmpty(t, tag)

				resp := send(cred.apiKey, tag)

				//nolint:errcheck // best-effort cleanup in defer
				defer func() { _ = resp.Body.Close() }()

				assert.Equal(t, cred.wantStatus, resp.StatusCode)

				if cred.wantStatus == http.StatusUnauthorized {
					assert.Empty(t, resp.Header.Get(protocol.HeaderETag), "a refusal carries no tag")
				}
			})
		}
	}
}
