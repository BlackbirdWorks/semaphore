package webhookexporter_test

import (
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/webhookexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// Concurrent exports each build their own headers: the configured map is not written and the exports do not race.
func TestExporter_ConcurrentExportsKeepTheHeaders(t *testing.T) {
	t.Parallel()

	serverURL := httpsink.Serve(t,
		http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }),
	)

	configured := map[string][]string{"X-Team": {"a"}}
	hook := &webhookexporter.Exporter{
		HTTPClient:  testclient.New(t),
		EndpointURL: serverURL,
		Secret:      "k",
		Headers:     configured,
	}

	var group sync.WaitGroup

	for range 8 {
		group.Go(func() {
			assert.NoError(t, hook.Export(t.Context(), []exporter.ExportableEvent{}))
		})
	}

	group.Wait()

	assert.Equal(t, map[string][]string{"X-Team": {"a"}}, configured, "the configured headers are never written")
}

// The request has a length and a body that can be sent again: the server sees a Content-Length, no chunked upload.
func TestExporter_RequestHasContentLength(t *testing.T) {
	t.Parallel()

	var (
		length   int64
		encoding []string
	)

	serverURL := httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		length, encoding = r.ContentLength, r.TransferEncoding

		w.WriteHeader(http.StatusOK)
	}))

	hook := &webhookexporter.Exporter{HTTPClient: testclient.New(t), EndpointURL: serverURL}
	require.NoError(t, hook.Export(t.Context(), []exporter.ExportableEvent{}))

	assert.Positive(t, length)
	assert.Empty(t, encoding)
}

// A refused export names the status and a bounded, single-line piece of the answer.
func TestExporter_RefusalCarriesTheAnswer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		reply    string
		want     string
		wantNone string
	}{
		{name: "a short reply", reply: "bad signature", want: "HTTP Code 400 received, response: bad signature"},
		{name: "lines are joined", reply: "line one\nline\ttwo\r\n", want: "response: line one line two"},
		{name: "an empty reply", reply: "", want: "HTTP Code 400 received, response: "},
		{
			name: "a long reply is cut", reply: strings.Repeat("a", 2000),
			want: "response: " + strings.Repeat("a", 512), wantNone: strings.Repeat("a", 513),
		},
		{
			name:     "a two byte character split by the limit is dropped",
			reply:    strings.Repeat("a", 511) + "\u00e9" + "b",
			want:     "response: " + strings.Repeat("a", 511),
			wantNone: "\ufffd",
		},
		{
			name:     "a three byte character split by the limit is dropped",
			reply:    strings.Repeat("a", 510) + "\u65e5" + "b",
			want:     "response: " + strings.Repeat("a", 510),
			wantNone: "\ufffd",
		},
		{
			name: "a character that ends at the limit is kept", reply: strings.Repeat("a", 510) + "\u00e9" + "b",
			want: "response: " + strings.Repeat("a", 510) + "\u00e9", wantNone: "\u00e9b",
		},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			serverURL := httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(http.StatusBadRequest)
				//nolint:errcheck // best-effort write in test handler or fake
				_, _ = w.Write([]byte(tcase.reply))
			}))

			hook := &webhookexporter.Exporter{HTTPClient: testclient.New(t), EndpointURL: serverURL}
			err := hook.Export(t.Context(), []exporter.ExportableEvent{})

			require.Error(t, err)
			assert.Contains(t, err.Error(), tcase.want)
			assert.NotContains(t, err.Error(), "\n")

			if tcase.wantNone != "" {
				assert.NotContains(t, err.Error(), tcase.wantNone)
			}
		})
	}
}
