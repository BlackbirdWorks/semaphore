package microsoftteamsnotifier_test

import (
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/microsoftteamsnotifier"
)

const webhookURL = "https://prod-22.francecentral.logic.azure.com:443/workflows/XXXXXX/triggers/manual/paths/invoke" +
	"?api-version=2016-06-01&sp=%2Ftriggers%2Fmanual%2Frun&sv=1.0&sig=XXX"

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

			transport := newMockRoundTripper(http.StatusAccepted)
			teams := microsoftteamsnotifier.Notifier{
				MicrosoftTeamsWebhookURL: webhookURL,
				HTTPClient:               &http.Client{Transport: transport},
				Hostname:                 tt.hostname,
			}

			require.NoError(t, teams.Notify(t.Context(), diff))
			assert.Contains(t, transport.requestBody, tt.want)
		})
	}
}
