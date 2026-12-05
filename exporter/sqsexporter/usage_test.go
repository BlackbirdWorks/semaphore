package sqsexporter_test

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/sqsexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/usagefixture"
)

func TestExporter_Export_Usage(t *testing.T) {
	t.Parallel()

	fake := newFakeSQS(t, http.StatusOK)
	exp := &sqsexporter.Exporter{QueueURL: queueX, AwsConfig: config(fake, regionEU, keyA)}

	require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))

	got := fake.messages()
	require.Len(t, got, 2)

	assert.Equal(t, []string{usagefixture.JSONFirst(), usagefixture.JSONSecond()}, []string{got[0].Body, got[1].Body})
}
