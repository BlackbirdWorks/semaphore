package flagruntime_test

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
)

const (
	changeGoldenFile   = "change.golden.json"
	changeGoldenUpdate = "GOLDEN_UPDATE"
)

// The answer of the flag change endpoint is a client contract: its bytes stay what they were, for a flag set with
// plain flags and for one whose flags use segments (their hashes carry the members of the segments).
// GOLDEN_UPDATE=1 rewrites the file.
func TestChange_GoldenBytes(t *testing.T) {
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

	path := filepath.Join("testdata", changeGoldenFile)

	if os.Getenv(changeGoldenUpdate) != "" {
		require.NoError(t, os.WriteFile(path, append(gotJSON, '\n'), 0o600))
	}

	want, err := os.ReadFile(path)
	require.NoError(t, err, "missing golden file, run with GOLDEN_UPDATE=1")
	require.JSONEq(t, string(want), string(gotJSON))
}
