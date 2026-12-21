package semaphore_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// An evaluation without a context records its event like one with an empty context, and does not panic.
func TestVariationWithoutContextRecordsItsEvent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		call func(client *semaphore.Client)
		name string
	}{
		{name: "bool", call: func(c *semaphore.Client) {
			_, err := c.BoolVariation(fixtures.FlagKeyTest, nil, false)
			assert.NoError(t, err)
		}},
		{name: "bool details", call: func(c *semaphore.Client) {
			_, err := c.BoolVariationDetails(fixtures.FlagKeyTest, nil, false)
			assert.NoError(t, err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			exp := &queueTestExporter{bulk: true}
			client, err := semaphore.New(&semaphore.Config{
				PollingInterval:                 time.Hour,
				Retriever:                       &fileretriever.Retriever{Path: fixtures.FlagConfigYAMLPath},
				DataExporters:                   []semaphore.DataExporter{{Exporter: exp, FlushInterval: time.Hour}},
				LeveledLogger:                   nil,
				Name:                            nil,
				EvaluationContextEnrichment:     nil,
				Segments:                        nil,
				SegmentProvider:                 nil,
				PersistentFlagConfigurationFile: "",
				FileFormat:                      "",
				Environment:                     "",
				Notifiers:                       nil,
				Retrievers:                      nil,
				DataExporter: semaphore.DataExporter{
					Exporter:          nil,
					ExporterEventType: "",
					FlushInterval:     0,
					MaxEventInMemory:  0,
					MaxQueuedEvents:   0,
				},
				EventQueueSize:             0,
				ExporterCleanQueueInterval: 0,
				StartWithRetrieverError:    false,
				Offline:                    false,
				DisableNotifierOnInit:      false,
				EnablePollingJitter:        false,
			})
			require.NoError(t, err)

			assert.NotPanics(t, func() { tt.call(client) })

			client.Close()
			assert.Equal(t, int64(1), exp.events.Load())
		})
	}
}

// The reads of the flags in the cache of a client that is not there answer with an error, as the other entry points do.
func TestFlagsFromCacheOnANilClient(t *testing.T) {
	t.Parallel()

	var client *semaphore.Client

	tests := []struct {
		call func(t *testing.T)
		name string
	}{
		{name: "read only", call: func(t *testing.T) {
			t.Helper()

			_, err := client.FlagsFromCacheReadOnly()
			require.Error(t, err)
		}},
		{name: "with context", call: func(t *testing.T) {
			t.Helper()

			_, err := client.FlagsFromCacheWithContext(t.Context())
			require.Error(t, err)
		}},
		{name: "copy", call: func(t *testing.T) {
			t.Helper()

			_, err := client.FlagsFromCache()
			require.Error(t, err)
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.NotPanics(t, func() { tt.call(t) })
		})
	}
}
