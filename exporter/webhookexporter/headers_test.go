package webhookexporter_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/webhookexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// A header named in lower case (as a configuration file can name it) never goes out next to the canonical one the
// exporter sets, and the Meta of the caller is not written.
func TestExporter_HeadersCanonicalAndMetaKept(t *testing.T) {
	t.Parallel()

	var seen http.Header

	url := httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.Header.Clone()

		w.WriteHeader(http.StatusOK)
	}))

	meta := map[string]string{"team": "a"}
	hook := &webhookexporter.Exporter{
		HTTPClient:  testclient.New(t),
		EndpointURL: url,
		Secret:      "k",
		Meta:        meta,
		Headers: map[string][]string{
			"content-type":        {"text/plain"},
			"x-hub-signature-256": {"forged"},
			"x-team":              {"a", "b"},
		},
	}

	require.NoError(t, hook.Export(t.Context(), []exporter.ExportableEvent{}))

	assert.Len(t, seen.Values("Content-Type"), 1)
	assert.Equal(t, "application/json", seen.Get("Content-Type"))
	assert.Len(t, seen.Values("X-Hub-Signature-256"), 1)
	assert.NotEqual(t, "forged", seen.Get("X-Hub-Signature-256"))
	assert.Equal(t, []string{"a", "b"}, seen.Values("X-Team"))
	assert.Equal(t, map[string]string{"team": "a"}, meta, "the Meta of the caller is never written")
}
