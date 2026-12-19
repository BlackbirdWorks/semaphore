package webhooknotifier_test

import (
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/webhooknotifier"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
)

// A redirect from the webhook is never followed: the secret header and the signed body stay at the configured URL.
func TestNotifier_Notify_RefusesRedirects(t *testing.T) {
	t.Parallel()

	var reached atomic.Int64

	target := httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached.Add(1)

		w.WriteHeader(http.StatusOK)
	}))

	redirecting := httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target, http.StatusTemporaryRedirect)
	}))

	hook := &webhooknotifier.Notifier{
		EndpointURL: redirecting, Secret: testSecret(), Headers: map[string][]string{"X-Key": {"v"}},
	}

	diff := notifier.DiffCache{Added: map[string]flagdef.Flag{"f": &flagdef.InternalFlag{}}}
	require.Error(t, hook.Notify(t.Context(), diff), "the redirect answer is a failed call")

	assert.Zero(t, reached.Load(), "the redirect target is never called")
}
