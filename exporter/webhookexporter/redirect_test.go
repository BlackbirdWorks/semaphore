package webhookexporter_test

import (
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/webhookexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
)

// A redirect from the webhook is never followed: the secret header and the signed body stay at the configured URL.
func TestExporter_Export_RefusesRedirects(t *testing.T) {
	t.Parallel()

	var reached atomic.Int64

	target := httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Add(1)

		w.WriteHeader(http.StatusOK)
	}))

	redirecting := httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target, http.StatusTemporaryRedirect)
	}))

	hook := &webhookexporter.Exporter{
		EndpointURL: redirecting,
		Secret:      "k",
		Headers:     map[string][]string{"X-Key": {"v"}},
	}

	err := hook.Export(t.Context(), []exporter.ExportableEvent{})

	require.Error(t, err, "the redirect answer is a failed export")
	assert.Zero(t, reached.Load(), "the redirect target is never called")
}
