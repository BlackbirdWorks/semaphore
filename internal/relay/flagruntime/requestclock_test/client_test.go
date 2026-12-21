package requestclock_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/retriever/fileretriever"
)

const clientFlags = "../../../../testdata/client/all_flags/config_flag/flag-config-all-flags.yaml"

// The library client stamps one answer with one timestamp too: the clock of this package moves one second at every
// read, so a read for each flag would show as different seconds.
func TestClient_OneTimestampPerAnswer(t *testing.T) {
	t.Parallel()

	client, err := semaphore.New(
		&semaphore.Config{
			Retriever:                       &fileretriever.Retriever{Path: clientFlags},
			LeveledLogger:                   nil,
			Name:                            nil,
			EvaluationContextEnrichment:     nil,
			Segments:                        nil,
			SegmentProvider:                 nil,
			PersistentFlagConfigurationFile: "",
			FileFormat:                      "",
			Environment:                     "",
			Notifiers:                       nil,
			DataExporters:                   nil,
			Retrievers:                      nil,
			DataExporter: semaphore.DataExporter{
				Exporter:          nil,
				ExporterEventType: "",
				FlushInterval:     0,
				MaxEventInMemory:  0,
				MaxQueuedEvents:   0,
			},
			PollingInterval:            0,
			EventQueueSize:             0,
			ExporterCleanQueueInterval: 0,
			StartWithRetrieverError:    false,
			Offline:                    false,
			DisableNotifierOnInit:      false,
			EnablePollingJitter:        false,
		},
	)
	require.NoError(t, err)

	t.Cleanup(client.Close)

	every := ffcontext.NewEvaluationContext("user-1")

	tests := []struct {
		name  string
		ctx   ffcontext.Context
		names []string
	}{
		{name: "every flag", ctx: every},
		{name: "named flags", ctx: every, names: []string{"test-flag0", "test-flag1"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			states := client.FlagStates(tt.ctx, tt.names)
			flags := states.GetFlags()
			require.GreaterOrEqual(t, len(flags), 2)

			seen := map[int64]int{}
			for _, state := range flags {
				seen[state.Timestamp]++
			}

			assert.Len(t, seen, 1, "one timestamp for the whole answer: %v", seen)
		})
	}
}
