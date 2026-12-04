package relaycore_test

import (
	jsonv2 "encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// The status body of the flag sources always carries the counters of the work: a reader must not take a missing
// "running" for zero.
func TestFlagSourcesStatus_RunningIsAlwaysWritten(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantRunning string
		stats       flagsource.Stats
	}{
		{name: "an idle source", stats: flagsource.Stats{}, wantRunning: `"running":0`},
		{name: "a pass in progress", stats: flagsource.Stats{Running: 2}, wantRunning: `"running":2`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			body, err := jsonv2.Marshal(relaycore.FlagSourcesStatus{Source: tt.stats}, jsonkit.Wire())
			require.NoError(t, err)
			assert.Contains(t, string(body), `"passes":0`)
			assert.Contains(t, string(body), tt.wantRunning)
		})
	}
}
