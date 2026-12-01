package relaycore_test

import (
	"log/slog"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
)

// TestCore_Status: a flag file with an invalid flag is refused as a whole, so no flag is rejected in the engine: the
// counters of rejected flags stay at zero, and the status of the flag data counts the flag set file that cannot be
// served as it is.
func TestCore_Status(t *testing.T) {
	t.Parallel()

	const (
		goodAndBad = "good:\n  variations: {a: 1}\n  defaultRule: {variation: a}\nbad:\n  defaultRule: {variation: a}\n"
		bothBad    = "good:\n  defaultRule: {variation: a}\nbad:\n  defaultRule: {variation: a}\n"
	)

	tests := []struct {
		name        string
		versions    []string
		wantInvalid int
	}{
		{name: "valid", versions: []string{string(flagsYAML(1))}},
		{name: "invalid from the start", versions: []string{goodAndBad}, wantInvalid: 1},
		{name: "same content again", versions: []string{goodAndBad, goodAndBad, goodAndBad}, wantInvalid: 1},
		{name: "every flag invalid", versions: []string{goodAndBad, bothBad}, wantInvalid: 1},
		{name: "fixed", versions: []string{goodAndBad, string(flagsYAML(1))}},
		{name: "fixed then broken", versions: []string{goodAndBad, string(flagsYAML(1)), goodAndBad}, wantInvalid: 1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir()
			put := filePut(t, dir)
			opts := secretOptions(map[string]string{hookEnv: deadURL})
			deps, harness := newDeps(t, opts)

			put("flagsets/one.yaml", []byte(setFileOne))
			put("flags/a.yaml", []byte(tt.versions[0]))
			harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
			harness.settle(t)

			for _, version := range tt.versions[1:] {
				put("flags/a.yaml", []byte(version))

				_, err := harness.core.Refresh(t.Context())
				require.NoError(t, err)
				harness.settle(t)
			}

			// a pass that the flag data has handled
			_, err := harness.core.Refresh(t.Context())
			require.NoError(t, err)
			harness.settle(t)

			status := harness.core.Status()
			assert.Len(t, status.FlagSources.Data.Invalid, tt.wantInvalid)
			assert.Zero(t, status.Reloads.FlagsRejected[relaycore.RejectedKept])
			assert.Zero(t, status.Reloads.FlagsRejected[relaycore.RejectedDropped])
		})
	}
}

// The unknown fields of the flag files are logged again when the paths change while their count stays, and not when
// the same paths come again.
func TestCore_UnknownFieldsLogsWhenPathChangesWithSameCount(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	put := filePut(t, dir)

	logs := &syncBuffer{}
	opts := secretOptions(map[string]string{hookEnv: deadURL})
	deps, harness := newDeps(t, opts)
	deps.Logger = slog.New(slog.NewTextHandler(logs, nil))

	flagWith := func(extraKey string) []byte {
		return []byte(
			flagName + ":\n  " + extraKey + ": secret\n  variations:\n    v: 1\n  defaultRule:\n    variation: v\n",
		)
	}

	const line = `msg="unknown fields in flag files and segments files"`

	put("flagsets/one.yaml", []byte(setFileOne))
	put("flags/a.yaml", flagWith("extraOne"))

	harness.start(t, parse(t, fileDoc(dir, ""), opts), deps)
	harness.settle(t)
	harness.awaitGeneration(t, 1)

	assert.Equal(t, 1, strings.Count(logs.String(), line))
	assert.Contains(t, logs.String(), "f.extraOne")

	// extraOne becomes extraTwo: the count stays 1, so the change of the path logs a new line
	put("flags/a.yaml", flagWith("extraTwo"))
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	assert.Equal(t, 2, strings.Count(logs.String(), line))
	assert.Contains(t, logs.String(), "f.extraTwo")

	// the same count and path again logs nothing, and no value is ever logged
	put("flags/b.yaml", []byte("# a file the flag set does not name\n"))
	harness.poll(t)

	assert.Equal(t, 2, strings.Count(logs.String(), line))
	assert.NotContains(t, logs.String(), "secret")
}
