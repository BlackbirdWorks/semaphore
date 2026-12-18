package webhooknotifier_test

import (
	jsonv2 "encoding/json/v2"
	"net/http"
	"os"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/notifier/webhooknotifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	givenHost       = "given-host"
	metaHostnameKey = "hostname"
)

func TestNotifier_Notify_MachineName(t *testing.T) {
	t.Parallel()

	own, err := os.Hostname()
	require.NoError(t, err)
	require.NotEmpty(t, own)

	tests := []struct {
		name     string
		hostname string
		meta     map[string]string
		want     string
	}{
		{name: "an explicit Hostname is sent", hostname: givenHost, want: givenHost},
		{
			name: "a hostname key in Meta wins over Hostname", hostname: givenHost,
			meta: map[string]string{metaHostnameKey: "meta-host"}, want: "meta-host",
		},
		{name: "no Hostname set: the machine's name is sent", hostname: "", want: own},
	}

	diff := notifier.DiffCache{Added: map[string]flagdef.Flag{"added": &flagdef.InternalFlag{}}}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := httpsink.New(t, http.StatusOK)
			hook := webhooknotifier.Notifier{
				HTTPClient:  testclient.New(t),
				EndpointURL: sink.URL,
				Hostname:    tt.hostname,
				Meta:        tt.meta,
			}

			require.NoError(t, hook.Notify(t.Context(), diff))

			reqs := sink.Requests()
			require.Len(t, reqs, 1)

			var got struct {
				Meta map[string]string `json:"meta"`
			}

			require.NoError(t, jsonv2.Unmarshal([]byte(reqs[0].Body), &got, jsonkit.Lenient()))
			assert.Equal(t, tt.want, got.Meta[metaHostnameKey])
		})
	}
}
