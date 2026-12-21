//go:build docker || unix

package relaycore_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// flagsRestart is the restart of a relay that runs on flag set files while the store is down: the cache directory
// serves what the last run applied, and the generation goes on from it when the store is back.
type flagsRestart struct {
	store *flagStore
	// down and up make the store unreachable and reachable again.
	down, up func()
}

func runFlagsRestart(t *testing.T, scenario *flagsRestart) {
	t.Helper()

	opts := secretOptions(scenario.store.env)

	scenario.store.put("flags/a.yaml", flagsYAML(1))
	scenario.store.put("flagsets/one.yaml", []byte(setFileOne))

	doc := scenario.store.doc

	// the first run applies generation 1 and writes it to the cache directory when it stops
	first := startFlags(t, doc, opts, scenario.store)
	first.awaitGeneration(t, 1)

	first.cancel()

	stop, cancel := context.WithTimeout(context.Background(), waitBound)
	defer cancel()

	require.NoError(t, first.core.Shutdown(stop))

	// the second run starts with the store down: it serves the restored generation
	scenario.down()

	second := startFlags(t, doc, opts, scenario.store)
	second.awaitGeneration(t, 1)

	second.wantServes(t, keyOne, flagruntime.RouteFlagSet, 1)

	// with the store back and a changed file, the generation goes above the restored one
	scenario.up()
	scenario.store.put("flags/a.yaml", flagsYAML(5))
	second.poll(t)
	second.awaitGeneration(t, 2)

	second.wantServes(t, keyOne, flagruntime.RouteFlagSet, 5)
}
