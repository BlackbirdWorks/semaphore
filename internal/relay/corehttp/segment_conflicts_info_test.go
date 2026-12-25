package corehttp_test

import (
	"encoding/json/v2"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// /info lists the skipped segment definitions of a flag set under its segment counts, and nothing without one.
func TestInfo_SegmentConflicts(t *testing.T) {
	t.Parallel()

	tests := []struct {
		counts *flagruntime.SegmentCounts
		name   string
		want   string
	}{
		{
			name:   "no conflict: the keys are left out",
			counts: &flagruntime.SegmentCounts{Static: 1},
			want:   `{"static":1,"dynamic":0}`,
		},
		{
			name: "a conflict",
			counts: &flagruntime.SegmentCounts{
				Static: 1, ConflictCount: 1,
				Conflicts: []flagruntime.SegmentConflict{{Name: "beta", Kept: "c/a.yaml", Skipped: "c/b.yaml"}},
			},
			want: `{"static":1,"dynamic":0,"conflicts":[{"name":"beta","kept":"c/a.yaml","skipped":"c/b.yaml"}],` +
				`"conflictCount":1}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status := relaycore.Status{Source: relaycore.SourceStatus{Runtime: &flagruntime.Status{
				FlagSets: map[string]*flagruntime.FlagSetStatus{
					"a": {Name: "a", State: flagruntime.StateServing, Segments: tt.counts},
				},
			}}}

			got := infoOfStatus(t, &status)
			require.Len(t, got.FlagSets, 1)

			body, err := json.Marshal(got.FlagSets[0].Segments, jsonkit.Wire())
			require.NoError(t, err)
			assert.JSONEq(t, tt.want, string(body))
		})
	}
}
