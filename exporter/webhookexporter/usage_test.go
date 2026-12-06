package webhookexporter_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/webhookexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/httpsink"
	"github.com/blackbirdworks/semaphore/testhelpers/usagefixture"
)

func TestExporter_Export_Usage(t *testing.T) {
	t.Parallel()

	sink := httpsink.New(t, 200)
	exp := &webhookexporter.Exporter{EndpointURL: sink.URL, Meta: map[string]string{"hostname": "relay-1"}}

	require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))

	reqs := sink.Requests()
	require.Len(t, reqs, 1)
	assert.JSONEq(t,
		`{"meta":{"hostname":"relay-1"},"events":[`+usagefixture.JSONFirst()+`,`+usagefixture.JSONSecond()+`]}`,
		reqs[0].Body)
}
