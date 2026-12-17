package flagstate_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/flagstate"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// BenchmarkAllFlagsMarshal is the all flags answer for 200 flags whose metadata holds plain values, a nested object and
// a list, encoded as the response writer does. It reports; there is no assertion on the numbers.
func BenchmarkAllFlagsMarshal(b *testing.B) {
	flags := flagstate.NewAllFlagsSized(200)

	for i := range 200 {
		flags.AddFlag(fmt.Sprintf("flag-%03d", i), &flagstate.FlagState{
			Value:         i%2 == 0,
			Timestamp:     1700000000,
			VariationType: "on",
			TrackEvents:   false,
			Failed:        false,
			ErrorCode:     "",
			ErrorDetails:  "",
			Reason:        "TARGETING_MATCH",
			SegmentStatus: segment.StatusNone,
			Metadata: map[string]any{
				"team": "core", "level": 3, "ratio": 0.25, "tags": []any{"a", "b", 1},
				"owner": map[string]any{"name": "x", "id": 7},
			},
		})
	}

	var body []byte

	b.ReportAllocs()

	for b.Loop() {
		var err error

		body, err = jsonkit.Marshal(flags)
		require.NoError(b, err)
	}

	require.NotEmpty(b, body)
}
