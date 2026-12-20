package docstest_test

import (
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"os"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/configsync"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	methodPost = "post"
	methodGet  = "get"

	cachingPage = guideRoot + "/reference/client-caching-details.md"
)

func readText(t *testing.T, path string) string {
	t.Helper()

	raw, err := os.ReadFile(path)
	require.NoError(t, err)

	return string(raw)
}

// The metadata keys, query parameters, event type and header names that the page quotes are the ones of the code.
func TestClientCachingPageQuotesTheNamesOfTheCode(t *testing.T) {
	t.Parallel()

	page := readText(t, cachingPage)
	src := loadSources(t)

	tests := []struct {
		name string
		// quoted is the name as the code defines it, and as the page must spell it.
		quoted string
		want   string
	}{
		{name: "semaphore key", quoted: flagruntime.MetadataCacheable, want: "semaphore_cacheable"},
		{name: "legacy key", quoted: flagruntime.LegacyMetadataCacheable, want: "gofeatureflag_cacheable"},
		{name: "semaphore key of the OFREP handler", quoted: ofrep.MetadataCacheable, want: "semaphore_cacheable"},
		{
			name:   "legacy key of the OFREP handler",
			quoted: ofrep.LegacyMetadataCacheable,
			want:   "gofeatureflag_cacheable",
		},
		{name: "refetch etag parameter", quoted: configsync.QueryETag, want: "flagConfigEtag"},
		{name: "refetch date parameter", quoted: configsync.QueryLastModified, want: "flagConfigLastModified"},
		{name: "event type", quoted: model.OFREPSSEEventTypeRefetchEvaluation, want: "refetchEvaluation"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.quoted, "the code renamed it: update the page")
			assert.Contains(t, page, tt.want)
		})
	}

	fields := []string{
		"etag", "lastModified", "type", "eventStreams", "inactivityDelaySec", "added", "updated", "deleted",
	}
	for _, field := range fields {
		assert.True(t, src.tags[field], "json field %q of the code", field)
		assert.Contains(t, page, field)
	}

	for _, header := range []string{`header:"If-None-Match"`, `header:"Last-Modified"`, `"ETag"`, `"apiKey"`} {
		assert.Contains(t, src.text, header)
		assert.Contains(t, page, strings.Trim(strings.TrimPrefix(header, "header:"), `"`))
	}

	assert.Contains(t, src.text, "semaphore_segmentStatus")
	assert.Contains(t, page, "semaphore_segmentStatus")
}

// The endpoints that the page lists exist, and exactly the ones that it says answer a conditional request do.
func TestClientCachingPageEndpointsMatchTheOpenAPIDocument(t *testing.T) {
	t.Parallel()

	page := readText(t, cachingPage)

	var doc struct {
		Paths map[string]map[string]struct {
			Responses  map[string]jsontext.Value `json:"responses"`
			Parameters []struct {
				Name string `json:"name"`
			} `json:"parameters"`
		} `json:"paths"`
	}

	raw, err := api.OpenAPIJSON()
	require.NoError(t, err)
	require.NoError(t, jsonv2.Unmarshal(raw, &doc, jsonkit.Lenient()))

	tests := []struct {
		method          string
		path            string
		wantConditional bool
	}{
		{method: methodPost, path: "/ofrep/v1/evaluate/flags", wantConditional: true},
		{method: methodPost, path: "/ofrep/v1/evaluate/flags/{key}", wantConditional: false},
		{method: methodGet, path: "/v1/flag/change", wantConditional: true},
		{method: methodPost, path: "/v1/flag/configuration", wantConditional: true},
		{method: methodPost, path: "/v1/feature/{flag_key}/eval", wantConditional: false},
		{method: methodPost, path: "/v1/allflags", wantConditional: false},
		{method: methodGet, path: "/stream/v1/sse/flag/change", wantConditional: false},
		{method: methodGet, path: "/stream/v1/ws/flag/change", wantConditional: false},
		{method: methodGet, path: "/ws/v1/flag/change", wantConditional: false},
	}

	for _, tt := range tests {
		t.Run(tt.method+" "+tt.path, func(t *testing.T) {
			t.Parallel()

			assert.Contains(t, page, tt.path+"`", "the page names the endpoint as code")
		})
	}

	for _, tt := range tests {
		operation, ok := doc.Paths[tt.path][tt.method]
		require.True(t, ok, "%s %s is in the OpenAPI document", tt.method, tt.path)

		var hasParam bool

		for _, param := range operation.Parameters {
			hasParam = hasParam || param.Name == "If-None-Match"
		}

		_, has304 := operation.Responses["304"]

		assert.Equal(t, tt.wantConditional, hasParam, "%s %s: If-None-Match parameter", tt.method, tt.path)
		assert.Equal(t, tt.wantConditional, has304, "%s %s: 304 response", tt.method, tt.path)
	}
}

// What the page says is not there yet is not in the code: when a later part of the issue adds it, this fails and the
// page has to change.
func TestClientCachingPageLimitsAreTrueOfTheCode(t *testing.T) {
	t.Parallel()

	page := readText(t, cachingPage)
	src := loadSources(t)

	assert.Contains(t, page, "Last-Event-ID")
	assert.Contains(t, src.text, "Last-Event-ID", "the relay handles Last-Event-ID: the page describes the resume")
	assert.Contains(t, page, "`retry:` field", "the stream sends a retry field")
	assert.Contains(t, src.text, `"retry: "`, "the stream sends a retry field")
	assert.Contains(
		t,
		src.text,
		`QueryValue(r.URL.RawQuery, "apiKey")`,
		"the streams still read the key from the query",
	)
	assert.Contains(t, page, "`apiKey` query parameter")
	// "the relay does not replay events" is a behaviour, asserted by TestSSEServiceDoesNotReplayEventsToANewClient in
	// internal/relay/service/stream
}

// The page is reachable: listed in the index and in the sidebar.
func TestClientCachingPageIsListed(t *testing.T) {
	t.Parallel()

	assert.Contains(t, readText(t, guideRoot+"/overview.md"), "(reference/client-caching-details.md)")
	assert.Contains(t, readText(t, docsRoot+"/.vitepress/config.mts"), "link: '/reference/client-caching-details'")
}
