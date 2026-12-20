package polling_test

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

// RefreshFiles runs a pass of the places that hold the files, and of no other place; a place that holds several of
// the files has one pass; files that no place holds are a pass of every place.
func TestSource_RefreshFiles(t *testing.T) {
	t.Parallel()

	refA := flagsource.Ref{Connection: "a", Key: setsPrefix + "a.yaml"}
	refA2 := flagsource.Ref{Connection: "a", Key: setsPrefix + "other.yaml"}
	refB := flagsource.Ref{Connection: "b", Key: setsPrefix + "b.yaml"}
	refNone := flagsource.Ref{Connection: "c", Key: setsPrefix + "c.yaml"}

	tests := []struct {
		name  string
		files []flagsource.Ref
		// wantA and wantB are the passes that the call adds to the place.
		wantA uint64
		wantB uint64
	}{
		{name: "a file of the first place", files: []flagsource.Ref{refA}, wantA: 1, wantB: 0},
		{name: "a file of the second place", files: []flagsource.Ref{refB}, wantA: 0, wantB: 1},
		{name: "two files of one place", files: []flagsource.Ref{refA, refA2}, wantA: 1, wantB: 0},
		{name: "files of both places", files: []flagsource.Ref{refA, refB}, wantA: 1, wantB: 1},
		{name: "a file that no place holds", files: []flagsource.Ref{refNone}, wantA: 1, wantB: 1},
		{name: "no file", files: nil, wantA: 1, wantB: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				rig, _, _ := twoSources(t)

				synctest.Wait()

				snapshot := rig.src.Stats()
				before := statsOf(&snapshot)

				require.NoError(t, rig.src.RefreshFiles(t.Context(), tt.files))

				snapshot = rig.src.Stats()
				after := statsOf(&snapshot)

				assert.Equal(t, tt.wantA, after[scopeA().String()].Attempts-before[scopeA().String()].Attempts)
				assert.Equal(t, tt.wantB, after[scopeB().String()].Attempts-before[scopeB().String()].Attempts)

				rig.stop(t)
			})
		})
	}
}
