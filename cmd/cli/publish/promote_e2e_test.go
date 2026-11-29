//go:build docker

package publish_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
)

// A canary channel is published with --channel, promoted to stable with the conditional-write protocol on the
// emulator, and a second promotion has nothing to write.
func TestE2EPromoteCanaryToStable(t *testing.T) {
	t.Parallel()

	env := newE2E(t)

	out, err := runCLI(t, env.deps, env.dir, optConfig, env.config)
	require.NoError(t, err, out)

	env.write(t, "flags/checkout.yaml", e2eFlagsExtra)

	out, err = runCLI(t, env.deps, env.dir, optConfig, env.config, optChannel, chanCanary)
	require.NoError(t, err, out)
	assert.Contains(t, out, "to manifests/canary.yaml, channel canary")

	stableBefore := env.get(t, manifestKey)
	assert.Equal(t, uint64(1), unmarshalManifest(t, stableBefore).Generation, "canary is not stable")

	out, err = runCLI(t, env.deps, promoteWord, "--from", chanCanary, "--to", chanStable, "--dry-run",
		optConfig, env.config)
	require.NoError(t, err, out)
	assert.Contains(t, out, "dry run: would write generation 2 of channel stable")
	assert.Equal(t, stableBefore, env.get(t, manifestKey))

	out, err = runCLI(t, env.deps, promoteWord, "--from", chanCanary, "--to", chanStable, optConfig, env.config)
	require.NoError(t, err, out)
	assert.Contains(t, out, "promoted channel canary generation 1 to channel stable: wrote generation 2 (was 1)")

	live := env.readManifest(t)
	assert.Equal(t, uint64(2), live.Generation)
	assert.Equal(t, chanStable, live.Channel)
	assert.Equal(t, unmarshalManifest(t, env.get(t, "manifests/canary.yaml")).Objects, live.Objects)
	assert.Equal(t, env.get(t, manifestKey), env.get(t, historyTwo))

	env.count.put.Store(0)

	out, err = runCLI(t, env.deps, promoteWord, "--from", chanCanary, "--to", chanStable, optConfig, env.config)
	require.NoError(t, err, out)
	assert.Contains(t, out, "no change")
	assert.Zero(t, env.count.put.Load())

	out, err = runCLI(t, env.deps, verifyWord, optConfig, env.config)
	require.NoError(t, err, out)

	// a source channel that was never published
	_, err = runCLI(t, env.deps, promoteWord, "--from", "beta", "--to", chanStable, optConfig, env.config)
	require.Error(t, err)
	assert.Equal(t, helper.ExitVerify, helper.ExitCodeOf(err))
}
