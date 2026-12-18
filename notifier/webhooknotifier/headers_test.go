package webhooknotifier_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/webhooknotifier"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// A header named in lower case (as a configuration file can name it) never goes out next to the canonical one the
// notifier sets, and the Meta of the caller is not written.
func TestNotifier_Notify_HeadersCanonicalAndMetaKept(t *testing.T) {
	t.Parallel()

	var seen http.Header

	url := httpsink.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		seen = r.Header.Clone()

		w.WriteHeader(http.StatusOK)
	}))

	meta := map[string]string{"team": "a"}
	hook := &webhooknotifier.Notifier{
		HTTPClient:  testclient.New(t),
		EndpointURL: url,
		Secret:      testSecret(),
		Meta:        meta,
		Headers: map[string][]string{
			"content-type":        {"text/plain"},
			"x-hub-signature-256": {"forged"},
			"x-team":              {"a", "b"},
		},
	}

	diff := notifier.DiffCache{Added: map[string]flagdef.Flag{"f": &flagdef.InternalFlag{}}}
	require.NoError(t, hook.Notify(t.Context(), diff))

	assert.Len(t, seen.Values("Content-Type"), 1)
	assert.Equal(t, "application/json", seen.Get("Content-Type"))
	assert.Len(t, seen.Values("X-Hub-Signature-256"), 1)
	assert.NotEqual(t, "forged", seen.Get("X-Hub-Signature-256"))
	assert.Equal(t, []string{"a", "b"}, seen.Values("X-Team"))
	assert.Equal(t, map[string]string{"team": "a"}, meta, "the Meta of the caller is never written")
}
