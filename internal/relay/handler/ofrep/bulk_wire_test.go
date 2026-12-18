package ofrep_test

import (
	"encoding/json/v2"
	"net/http"
	"net/url"
	"slices"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

// TestEvaluateCtrl_BulkEvaluate_Wire: the status, the header names (as the standard library spells them) and values of
// a 200 and of a 304, and the URL of the event stream for an API key that needs escaping.
func TestEvaluateCtrl_BulkEvaluate_Wire(t *testing.T) {
	t.Parallel()

	keys := []string{"simple", "a+b&c=d", "with space", "100%", "k\u00e9y/\u4e16", "q?x=1#f", "semi;colon"}

	for _, key := range keys {
		t.Run(key, func(t *testing.T) {
			t.Parallel()

			subject := newRelay(t, relayConfig{stream: true})
			req := baseRequest().with(withAPIKey(key))

			first := subject.send(t, req)
			assert.Equal(t, http.StatusOK, first.status)
			assert.Equal(t, []string{"Content-Type", "Etag"}, headerNames(first.header))
			assert.Equal(t, []string{protocol.MIMEApplicationJSON}, first.header[protocol.HeaderContentType])
			require.Len(t, first.header["Etag"], 1)
			assert.NotEmpty(t, first.header["Etag"][0])

			var decoded struct {
				EventStreams []struct {
					URL string `json:"url"`
				} `json:"eventStreams"`
			}

			require.NoError(t, json.Unmarshal([]byte(first.body), &decoded, jsonkit.Lenient()))
			require.Len(t, decoded.EventStreams, 1)

			wantURL := streamURL + "/stream/v1/sse/flag/change?apiKey=" + url.QueryEscape(key)
			assert.Equal(t, wantURL, decoded.EventStreams[0].URL)

			again := subject.send(t, req.with(withMatch(first.header["Etag"][0])))
			assert.Equal(t, http.StatusNotModified, again.status)
			assert.Equal(t, []string{"Etag"}, headerNames(again.header))
			assert.Equal(t, first.header["Etag"], again.header["Etag"])
			assert.Empty(t, again.body)
		})
	}
}

func headerNames(header http.Header) []string {
	names := make([]string, 0, len(header))
	for name := range header {
		names = append(names, name)
	}

	slices.Sort(names)

	return names
}

// TestEvaluateCtrl_BulkEvaluate_sharedContentType: the Content-Type value that every answer of a controller shares is
// not changed by code that appends to the header of one answer, so the next answer has exactly one value.
func TestEvaluateCtrl_BulkEvaluate_sharedContentType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		cfg  relayConfig
		body string
	}{
		{name: "with the memo", body: vipBody},
		{name: "without the memo", cfg: relayConfig{memo: -1}, body: vipBody},
		{name: "another body", body: sizeBody},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			subject := newRelay(t, tt.cfg)
			req := baseRequest().with(withBody(tt.body))
			want := []string{protocol.MIMEApplicationJSON}

			first := subject.send(t, req)
			require.Equal(t, http.StatusOK, first.status)
			assert.Equal(t, want, first.header[protocol.HeaderContentType])

			// what a middleware or a writer of a later stage may do to the header of this answer
			first.header.Add(protocol.HeaderContentType, "text/plain")
			first.header.Add("Etag", "extra")

			assert.Equal(t, []string{protocol.MIMEApplicationJSON, "text/plain"}, first.header[protocol.HeaderContentType])

			second := subject.send(t, req)
			require.Equal(t, http.StatusOK, second.status)
			assert.Equal(t, want, second.header[protocol.HeaderContentType])
			assert.Len(t, second.header["Etag"], 1)

			third := subject.send(t, req.with(withAPIKey("another-key")))
			assert.Equal(t, want, third.header[protocol.HeaderContentType])
		})
	}
}
