package webhookexporter_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/webhookexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
	"github.com/blackbirdworks/semaphore/testhelpers/usagefixture"
)

func TestExporter_Export_Usage(t *testing.T) {
	t.Parallel()

	sink := httpsink.New(t, 200)
	exp := &webhookexporter.Exporter{
		HTTPClient:  testclient.New(t),
		EndpointURL: sink.URL,
		Meta:        map[string]string{hostnameKey: "relay-1"},
	}

	require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))

	reqs := sink.Requests()
	require.Len(t, reqs, 1)
	assert.JSONEq(t,
		`{"meta":{"hostname":"relay-1"},"events":[`+usagefixture.JSONFirst()+`,`+usagefixture.JSONSecond()+`]}`,
		reqs[0].Body)
}

// The hostname of the metadata is the Hostname of the exporter, and Meta wins over it.
func TestExporter_Export_Hostname(t *testing.T) {
	t.Parallel()

	tests := []struct {
		meta map[string]string
		name string
		host string
		want string
	}{
		{name: "the given host name", host: "relay-9", want: `{"hostname":"relay-9"}`},
		{name: "meta wins", host: "relay-9", meta: map[string]string{hostnameKey: "m"}, want: `{"hostname":"m"}`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sink := httpsink.New(t, 200)
			exp := &webhookexporter.Exporter{
				HTTPClient:  testclient.New(t),
				EndpointURL: sink.URL,
				Meta:        tt.meta,
				Hostname:    tt.host,
			}

			require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))

			reqs := sink.Requests()
			require.Len(t, reqs, 1)
			assert.Contains(t, reqs[0].Body, `"meta":`+tt.want)
		})
	}
}
