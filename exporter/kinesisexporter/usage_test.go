package kinesisexporter_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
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

// A usage record has the name of its flag set as partition key, its flag key without a flag set, and "default" with
// neither; a feature event keeps "default", as in GO Feature Flag.
func TestDefaultPartitionKey(t *testing.T) {
	t.Parallel()

	at := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	usage := func(flagSet, key string) exporter.ExportableEvent {
		return exporter.NewUsageEvent(flagSet, key, 1, at, at, at.Add(time.Minute))
	}

	tests := []struct {
		event exporter.ExportableEvent
		name  string
		want  string
	}{
		{name: "a usage record", event: usage("tenant", "my-flag"), want: "tenant"},
		{name: "a usage record without a flag set", event: usage("", "my-flag"), want: "my-flag"},
		{name: "a usage record without either", event: usage("", ""), want: "default"},
		{name: "a feature event", event: &exporter.FeatureEvent{Kind: "feature", UserKey: "u", Key: "f"}, want: "default"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, kinesisexporter.DefaultPartitionKey(t.Context(), tt.event))
		})
	}
}
