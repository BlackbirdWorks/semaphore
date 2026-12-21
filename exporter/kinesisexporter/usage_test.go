package kinesisexporter_test

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/kinesisexporter"
	"github.com/blackbirdworks/semaphore/testhelpers/usagefixture"
)

// wantDefault is the partition key that Kinesis gets when a record has no key of its own.
const wantDefault = "default"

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

// A usage record has the key of its flag as partition key, the name of its flag set without a key, and "default" with
// neither; a feature event keeps "default", as in GO Feature Flag. A key over the 256 characters that Kinesis takes is
// cut at a character boundary. A flag set name is at most 63 characters in the flag file validation (so it never needs
// the cut); a flag key has no bound there.
func TestDefaultPartitionKey(t *testing.T) {
	t.Parallel()

	used := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	usage := func(flagSet, key string) exporter.ExportableEvent {
		return exporter.NewUsageEvent(&exporter.UsageEventParams{
			FlagSet:     flagSet,
			Key:         key,
			Count:       1,
			LastUsed:    used,
			WindowStart: used,
			WindowEnd:   used.Add(time.Minute),
		})
	}

	// 3 bytes each: the 256th byte is inside a character
	wide := strings.Repeat("\u20ac", 100)

	tests := []struct {
		event exporter.ExportableEvent
		name  string
		want  string
	}{
		{name: "a usage record", event: usage("tenant", "my-flag"), want: "my-flag"},
		{name: "a usage record without a key", event: usage("tenant", ""), want: "tenant"},
		{name: "a usage record without either", event: usage("", ""), want: wantDefault},
		{name: "a key of 256", event: usage("", strings.Repeat("k", 256)), want: strings.Repeat("k", 256)},
		{name: "a key of 257", event: usage("", strings.Repeat("k", 257)), want: strings.Repeat("k", 256)},
		{
			name: "a flag set of the longest valid name", event: usage(strings.Repeat("s", 63), ""),
			want: strings.Repeat("s", 63),
		},
		{name: "a key cut inside a character", event: usage("", wide), want: strings.Repeat("\u20ac", 85)},
		{
			name: "a long key of continuation bytes only", event: usage("", strings.Repeat("\x80", 300)),
			want: wantDefault,
		},
		{name: "a feature event", event: newEvents(1)[0], want: wantDefault},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := kinesisexporter.DefaultPartitionKey(t.Context(), tt.event)
			assert.Equal(t, tt.want, got)
			assert.LessOrEqual(t, len(got), 256)
			assert.True(t, utf8.ValidString(got))
		})
	}
}
