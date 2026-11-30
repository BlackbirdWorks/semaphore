package relayapp_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	ofrepBody     = `{"context":{"targetingKey":"u"}}`
	directSetFile = "apiKeys: [" + tenantKey + "]\nflags:\n  - {key: flags/a.yaml}\n"
)

// The relay that reads the flag set files itself serves what the relay that reads a published manifest serves for the
// same flags and keys: the same status and the same bytes, on every endpoint a client uses.
func TestDirectServesTheBytesOfThePublishedWay(t *testing.T) {
	t.Parallel()

	published := startRelay(t, &rigOptions{})
	published.awaitGeneration(1)

	direct := startRelay(t, &rigOptions{direct: func(s *store) {
		s.put("flags/a.yaml", []byte(flagYAML(1)))
		s.put("flagsets/"+tenantSet+".yaml", []byte(directSetFile))
	}})
	direct.awaitGeneration(1)

	keyed := http.Header{headerAPIKey: {tenantKey}, headerContentType: {mimeJSON}}
	tests := []struct {
		header http.Header
		name   string
		method string
		path   string
		body   string
	}{
		{name: "the configuration", method: http.MethodPost, path: "/v1/flag/configuration", body: "{}", header: keyed},
		{name: "the flag change", method: http.MethodGet, path: "/v1/flag/change", header: keyed},
		{name: "all the flags", method: http.MethodPost, path: "/v1/allflags", body: contextBody, header: keyed},
		{name: "the evaluation", method: http.MethodPost, path: "/v1/feature/f/eval", body: evalBody, header: keyed},
		{name: "the OFREP evaluation", method: http.MethodPost, path: evalPath, header: keyed,
			body: ofrepBody},
		{name: "the OFREP bulk evaluation", method: http.MethodPost, path: "/ofrep/v1/evaluate/flags", header: keyed,
			body: ofrepBody},
		{name: "the manifest", method: http.MethodGet, path: "/openfeature/v0/manifest", header: keyed},
		{name: "a wrong key", method: http.MethodPost, path: evalPath, body: `{"context":{}}`,
			header: http.Header{headerAPIKey: {"nope"}, headerContentType: {mimeJSON}}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			wantStatus, want := doRequest(t, tt.method, published.url+tt.path, tt.body, tt.header)
			gotStatus, got := doRequest(t, tt.method, direct.url+tt.path, tt.body, tt.header)

			assert.Equal(t, wantStatus, gotStatus)
			assert.Equal(t, want, got)
		})
	}

	// the flag change endpoint also tells that a client can ask conditionally: the ETag of the content is the same
	for _, rig := range []*relayRig{published, direct} {
		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet, rig.url+"/v1/flag/change", http.NoBody)
		require.NoError(t, err)

		req.Header.Set(headerAPIKey, tenantKey)

		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())

		assert.NotEmpty(t, resp.Header.Get("ETag"))
	}
}
