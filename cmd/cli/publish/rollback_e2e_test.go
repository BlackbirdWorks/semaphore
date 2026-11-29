//go:build docker

package publish_test

import (
	"bytes"
	"context"
	"log/slog"
	"slices"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/controlplane"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const e2eFlagsExtra = e2eFlagsA + "checkout-extra:\n  variations: {a: 1, b: 2}\n  defaultRule: {variation: a}\n"

// e2eReplica is the engine of a relay replica that applies the generations it is given.
type e2eReplica struct {
	engine *flagruntime.Engine
	holder *flagruntime.Holder
	rounds chan flagruntime.RoundResult
}

func newE2EReplica(t *testing.T) *e2eReplica {
	t.Helper()

	replica := &e2eReplica{holder: flagruntime.NewHolder(), rounds: make(chan flagruntime.RoundResult, 1)}
	svc := flagdef.NewService()
	t.Cleanup(svc.Close)

	replica.engine = flagruntime.NewEngine(
		slog.New(slog.DiscardHandler),
		svc,
		replica.holder,
		flagruntime.WithHooks(
			flagruntime.Hooks{AfterRound: func(res flagruntime.RoundResult) { replica.rounds <- res }},
		),
	)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})

	go func() {
		defer close(done)

		replica.engine.Run(ctx)
	}()

	t.Cleanup(func() {
		cancel()
		<-done
	})

	return replica
}

// apply reads the live manifest and its objects as a replica does, hands them to the engine and returns the
// generation it serves and the flag keys of the flag set of the API key.
func (r *e2eReplica) apply(t *testing.T, env *e2eEnv) (uint64, []string) {
	t.Helper()

	manifest := env.readManifest(t)
	content := &flagruntime.Content{Generation: manifest.Generation, Objects: map[string]flagruntime.Object{}}

	for i := range manifest.Objects {
		entry := &manifest.Objects[i]
		content.Objects[entry.Name] = flagruntime.Object{
			Kind: entry.Kind, Format: entry.Format, Bytes: env.get(t, entry.Key),
		}
	}

	r.engine.Submit(content)

	select {
	case res := <-r.rounds:
		require.Equal(t, flagruntime.OutcomeApplied, res.Outcome, res.Detail)
	case <-time.After(e2eBound):
		require.FailNow(t, "the replica did not apply the generation")
	}

	runtime := r.holder.Load()
	set, route := runtime.Route(canaryAPIKey)
	require.Equal(t, flagruntime.RouteFlagSet, route)

	keys := make([]string, 0, len(set.Flags))
	for key := range set.Flags {
		keys = append(keys, key)
	}

	slices.Sort(keys)

	return runtime.Generation, keys
}

// History keeps every published manifest write-once, a rollback publishes an older generation as a new higher one,
// and a replica converges on the older content with the higher generation.
func TestE2ERollbackConvergesAReplicaOnOlderContent(t *testing.T) {
	t.Parallel()

	env := newE2E(t)
	replica := newE2EReplica(t)

	out, err := runCLI(t, env.deps, env.dir, optConfig, env.config)
	require.NoError(t, err, out)

	generation, keys := replica.apply(t, env)
	assert.Equal(t, uint64(1), generation)
	assert.Equal(t, []string{e2eFlagNew}, keys)

	env.write(t, "flags/checkout.yaml", e2eFlagsExtra)

	out, err = runCLI(t, env.deps, env.dir, optConfig, env.config)
	require.NoError(t, err, out)

	generation, keys = replica.apply(t, env)
	assert.Equal(t, uint64(2), generation)
	assert.Equal(t, []string{"checkout-extra", e2eFlagNew}, keys)

	// Every published manifest has its write-once copy, the same bytes as the live manifest was written with.
	assert.Equal(t, env.get(t, manifestKey), env.get(t, historyTwo))
	assert.Equal(t, uint64(1), unmarshalManifest(t, env.get(t, historyOne)).Generation)

	out, err = runCLI(t, env.deps, verifyWord, optConfig, env.config)
	require.NoError(t, err, out)

	first := unmarshalManifest(t, env.get(t, historyOne))

	out, err = runCLI(t, env.deps, "rollback", "--to", "1", optConfig, env.config)
	require.NoError(t, err, out)
	assert.Contains(t, out, "rolled back to generation 1: wrote generation 3 (was 2)")

	live := env.readManifest(t)
	assert.Equal(t, uint64(3), live.Generation)
	assert.Equal(t, first.Objects, live.Objects, "the objects equal the ones of generation 1")
	assert.Equal(t, env.get(t, manifestKey), env.get(t, historyThree))

	generation, keys = replica.apply(t, env)
	assert.Equal(t, uint64(3), generation, "the replica serves a higher generation")
	assert.Equal(t, []string{e2eFlagNew}, keys, "with the older content")

	// The same rollback again has nothing to write.
	env.count.put.Store(0)

	out, err = runCLI(t, env.deps, "rollback", "--to", "1", optConfig, env.config)
	require.NoError(t, err, out)
	assert.Contains(t, out, "no change")
	assert.Zero(t, env.count.put.Load())

	out, err = runCLI(t, env.deps, verifyWord, optConfig, env.config)
	require.NoError(t, err, out)
}

// A rollback is refused, with the object named, when a listed object is gone or damaged, and nothing is written.
func TestE2ERollbackRefusesAnObjectThatIsGoneOrDamaged(t *testing.T) {
	t.Parallel()

	env := newE2E(t)

	out, err := runCLI(t, env.deps, env.dir, optConfig, env.config)
	require.NoError(t, err, out)

	victim := env.readManifest(t).Objects[0]

	env.write(t, "flags/checkout.yaml", e2eFlagsExtra)

	out, err = runCLI(t, env.deps, env.dir, optConfig, env.config)
	require.NoError(t, err, out)

	manifestBefore := env.get(t, manifestKey)

	// damaged: other bytes of the same size
	damaged := bytes.Clone(env.get(t, victim.Key))
	damaged[0] ^= 0x01

	_, err = env.client.PutObject(t.Context(), &s3.PutObjectInput{
		Bucket: aws.String(env.bucket), Key: aws.String(victim.Key), Body: bytes.NewReader(damaged),
	})
	require.NoError(t, err)

	out, err = runCLI(t, env.deps, "rollback", "--to", "1", optConfig, env.config)
	require.Error(t, err)
	assert.Equal(t, helper.ExitVerify, helper.ExitCodeOf(err))
	assert.Contains(t, err.Error(), victim.Key+" has another sha256", out)

	// gone
	_, err = env.client.DeleteObject(t.Context(), &s3.DeleteObjectInput{
		Bucket: aws.String(env.bucket), Key: aws.String(victim.Key),
	})
	require.NoError(t, err)

	out, err = runCLI(t, env.deps, "rollback", "--to", "1", optConfig, env.config)
	require.Error(t, err)
	assert.Equal(t, helper.ExitVerify, helper.ExitCodeOf(err))
	assert.Contains(t, err.Error(), victim.Name+" ("+victim.Key+")", out)

	assert.Equal(t, manifestBefore, env.get(t, manifestKey), "nothing was written")

	// no history copy of a generation that was never published
	out, err = runCLI(t, env.deps, "rollback", "--to", "9", optConfig, env.config)
	require.Error(t, err)
	assert.Equal(t, helper.ExitInvalid, helper.ExitCodeOf(err), out)
}

func unmarshalManifest(t *testing.T, body []byte) *controlplane.Manifest {
	t.Helper()

	manifest, _, err := controlplane.UnmarshalManifest(body)
	require.NoError(t, err)

	return manifest
}
