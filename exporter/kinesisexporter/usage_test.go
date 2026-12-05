package kinesisexporter_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter/kinesisexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/usagefixture"
)

func TestExporter_Export_Usage(t *testing.T) {
	t.Parallel()

	fake := newFakeKinesis(t, acceptAll)
	cfg := connection(fake)
	exp := &kinesisexporter.Exporter{
		AwsConfig: cfg, Settings: kinesisexporter.NewSettings(kinesisexporter.WithStreamName("usage")),
	}

	require.NoError(t, exp.Export(t.Context(), usagefixture.Records()))

	assert.Equal(t, [][]string{{usagefixture.JSONFirst(), usagefixture.JSONSecond()}}, fake.dataOf())
}
