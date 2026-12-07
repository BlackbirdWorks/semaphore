package flagdata_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A TOML flag file in which one flag has two keys for one field that differ only in case is a bad file: its flag set
// keeps its last good flags, the status names the flag and both spellings (no value), and the log tells it once.
func TestConsumer_Handle_ATOMLFlagFileWithACaseVariantKeyIsRefused(t *testing.T) {
	t.Parallel()

	const (
		fileSet  = "sets/a.yaml"
		setText  = "apiKeys: [k1]\nflags:\n  - {key: flags/a.toml}\n"
		flagTOML = "[f]\n[f.variations]\nv = 1\n[f.defaultRule]\nvariation = \"v\"\n"
		badTOML  = flagTOML + "Variation = \"v\"\n"
	)

	rig, logs := newLoggedRig(t)
	tomlSet := func(text string) {
		rig.feed(setEvent(fileSet, setText, map[string]string{"flags/a.toml": text}), pass(fileSet))
	}

	tomlSet(flagTOML)

	status := rig.cons.Status()
	require.Equal(t, 1, status.FlagSets)
	require.Empty(t, status.Invalid)

	tomlSet(badTOML)

	status = rig.cons.Status()
	assert.Equal(t, 1, status.FlagSets, "the flag set keeps its last good flags")

	prob := invalid(t, &status, fileSet)
	assert.True(t, prob.KeptPrevious)
	assert.Contains(
		t, prob.Reason,
		`flag "f": the keys "variation" and "Variation" name the same field and differ only in case`,
	)
	assert.NotContains(t, prob.Reason, `"v"`, "no value")

	tomlSet(badTOML)
	assert.Equal(t, 1, logs.warnings(t), "told once")

	tomlSet(flagTOML)

	status = rig.cons.Status()
	assert.Equal(t, 1, status.FlagSets)
	assert.Empty(t, status.Invalid)
}
