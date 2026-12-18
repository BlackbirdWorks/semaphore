package discordnotifier_test

import (
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/discordnotifier"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

func TestNotifier_Notify_MachineName(t *testing.T) {
	t.Parallel()

	own, err := os.Hostname()
	require.NoError(t, err)
	require.NotEmpty(t, own)

	tests := []struct {
		name     string
		hostname string
		want     string
	}{
		{name: "an explicit Hostname is sent", hostname: "given-host", want: "given-host"},
		{name: "no Hostname set: the machine's name is sent", hostname: "", want: own},
	}

	diff := notifier.DiffCache{Added: map[string]flagdef.Flag{"added": &flagdef.InternalFlag{}}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := httpsink.New(t, http.StatusOK)
			hook := discordnotifier.Notifier{
				HTTPClient:        testclient.New(t),
				DiscordWebhookURL: sink.URL,
				Hostname:          tt.hostname,
			}

			require.NoError(t, hook.Notify(t.Context(), diff))

			reqs := sink.Requests()
			require.Len(t, reqs, 1)
			assert.Contains(t, reqs[0].Body, tt.want)
		})
	}
}
