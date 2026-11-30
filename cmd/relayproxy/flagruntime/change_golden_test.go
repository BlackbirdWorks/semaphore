package flagruntime_test

import (
	"embed"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/testhelpers/fixture"
)

//go:embed testdata/fixtures
var fixturesFS embed.FS

// The answer of the flag change endpoint is a client contract: its bytes stay what they were, for a flag set with
// plain flags and for one whose flags use segments (their hashes carry the members of the segments).
// UPDATE_FIXTURES=1 rewrites the file.
func TestChange_Bytes(t *testing.T) {
	t.Parallel()

	harness := newRig(t, flagruntime.Hooks{})
	harness.start()

	first := harness.feed(content(1, objs{
		"f1":      obj(flagruntime.KindFlags, []byte(betaFlagYAML)),
		"f2":      flagsObj(1, "z", "y", "x"),
		segObject: segObj(docBetaUnused),
		setsName:  withSegmentSources(t),
	}))
	for range first.Events {
		harness.nextChange()
	}

	got := map[string]flagruntime.FlagChange{}

	for _, name := range []string{"a", "b"} {
		change, err := harness.holder.Load().FlagSets[name].Change()
		require.NoError(t, err)

		got[name] = change
	}

	gotJSON, err := json.MarshalIndent(got, "", "  ")
	require.NoError(t, err)

	fixture.Assert(t, fixturesFS, "change.json", append(gotJSON, '\n'))
}
