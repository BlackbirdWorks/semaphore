package relaycore_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/polling"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
)

// flagStore is a store of flag set files and flag files for the flag sources.
type flagStore struct {
	// env holds the secrets the file refers to.
	env    map[string]string
	put    func(key string, data []byte)
	remove func(key string)
	// tune adjusts the dependencies of the core.
	tune func(*relaycore.Deps)
	// after runs once the flag set is live and nothing changes; poll makes one round.
	after func(t *testing.T, poll func())
	// doc is the bootstrap file whose flagSets.sources point at the store.
	doc string
}

const setFileOne = "name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"

// flagTail is the part of a bootstrap file the flag sources shares: no jitter, an exporter and a notifier.
func flagTail(sources, cacheDir string) string {
	plane := ""
	if cacheDir != "" {
		plane = "controlPlane:\n  cacheDir: " + cacheDir + "\n"
	}

	return "flagSets:\n  jitter: 0\n  sources:\n" + sources + plane +
		"exporters:\n  tracked: {kind: log}\nnotifiers:\n  hook: {kind: webhook, endpointUrl: {fromEnv: " +
		hookEnv + "}}\n"
}

// runFlags is the path of a user to a client through the relay core: files in a store, the core finding the flag
// set files itself, and the evaluator answering for a key. Every change goes live after one poll.
func runFlags(t *testing.T, store *flagStore) {
	t.Helper()

	hookURL, _ := hookServer(t)
	store.env[hookEnv] = hookURL
	opts := secretOptions(store.env)

	store.put("flags/a.yaml", flagsYAML(1))
	store.put("flags/b.yaml", flagsYAML(2))
	store.put("flagsets/one.yaml", []byte(setFileOne))

	cfg := parse(t, store.doc, opts)
	rdeps, harness := newDeps(t, opts)

	if store.tune != nil {
		store.tune(rdeps)
	}

	harness.start(t, cfg, rdeps)
	harness.settle(t)

	// 1. a cold start serves the flag set, with no manifest anywhere
	harness.awaitGeneration(t, 1)

	got, route := harness.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)

	status := harness.core.Status().FlagSources.Data
	require.NotNil(t, status)
	assert.Equal(t, 1, status.FlagSets)
	assert.Empty(t, status.Invalid)

	if store.after != nil {
		store.after(t, func() { harness.poll(t) })
	}

	// 2. a changed flag file is live after one poll
	store.put("flags/a.yaml", flagsYAML(10))
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	got, _ = harness.value("key-one")
	assert.EqualValues(t, 10, got)

	// 3. a new flag set file with a new key and a flag file of its own, live after one poll
	setOne := harness.core.Holder().Load().FlagSets["one"]

	store.put("flagsets/team/two.yaml", []byte("apiKeys: [key-two]\nflags:\n  - {key: flags/b.yaml}\n"))
	harness.poll(t)
	harness.awaitGeneration(t, 3)

	got, route = harness.value("key-two")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 2, got, "the name of the flag set is the file name")
	assert.Same(t, setOne, harness.core.Holder().Load().FlagSets["one"])

	// 4. a flag set file that names a connection the bootstrap file does not have is refused, and the rest serves on
	store.put("flagsets/evil.yaml", []byte("apiKeys: [key-evil]\nflags:\n  - {connection: elsewhere, key: x.yaml}\n"))
	harness.poll(t)

	_, route = harness.value("key-evil")
	assert.Equal(t, flagruntime.RouteUnknown, route)

	status = harness.core.Status().FlagSources.Data
	require.Len(t, status.Invalid, 1)
	assert.Contains(t, status.Invalid[0].File, "evil.yaml")
	assert.Contains(t, status.Invalid[0].Reason, "elsewhere")

	// 5. a flag set file that breaks keeps its last good version
	store.put("flagsets/team/two.yaml", []byte("apiKeys: [key-two\n"))
	harness.poll(t)

	got, _ = harness.value("key-two")
	assert.EqualValues(t, 2, got)
	assert.True(t, harness.core.Status().FlagSources.Data.Invalid[len(harness.core.Status().FlagSources.Data.Invalid)-1].KeptPrevious)

	// 6. a removed flag set file removes the flag set and its key
	store.remove("flagsets/one.yaml")
	harness.poll(t)
	harness.awaitGeneration(t, 4)

	_, route = harness.value("key-one")
	assert.Equal(t, flagruntime.RouteUnknown, route)

	got, _ = harness.value("key-two")
	assert.EqualValues(t, 2, got)
}

// The direct way on a directory.
func TestE2E_DirectFiles(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	put := filePut(t, dir)

	runFlags(t, &flagStore{
		env: map[string]string{},
		put: put,
		remove: func(key string) {
			require.NoError(t, os.Remove(filepath.Join(dir, key)))
		},
		doc: "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n" +
			flagTail("    - {connection: src, prefix: flagsets/}\n", ""),
	})
}

// flagsRestart is the restart of a relay that runs on flag set files while the store is down: the cache directory
// serves what the last run applied, and the generation goes on from it when the store is back.
type flagsRestart struct {
	store *flagStore
	// down and up make the store unreachable and reachable again.
	down, up func()
}

func runFlagsRestart(t *testing.T, scenario *flagsRestart) {
	t.Helper()

	hookURL, _ := hookServer(t)
	scenario.store.env[hookEnv] = hookURL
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

	got, route := second.value("key-one")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)

	// with the store back and a changed file, the generation goes above the restored one
	scenario.up()
	scenario.store.put("flags/a.yaml", flagsYAML(5))
	second.poll(t)
	second.awaitGeneration(t, 2)

	got, _ = second.value("key-one")
	assert.EqualValues(t, 5, got)
}

func startFlags(t *testing.T, doc string, opts bootstrap.LoadOptions, store *flagStore) *rig {
	t.Helper()

	cfg := parse(t, doc, opts)
	deps, harness := newDeps(t, opts)

	if store.tune != nil {
		store.tune(deps)
	}

	harness.start(t, cfg, deps)
	harness.settle(t)

	return harness
}

// A change of flagSets.sources in the bootstrap file is applied by the reload, without a restart; a file that names a
// connection the process does not have, or that leaves the flag sources, is refused and the relay keeps what it has.
func TestCore_Reload_DirectSources(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	put := filePut(t, dir)
	conns := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n"
	sources := func(prefixes ...string) string {
		var list strings.Builder

		for _, prefix := range prefixes {
			list.WriteString("    - {connection: src, prefix: " + prefix + "}\n")
		}

		return conns + flagTail(list.String(), "")
	}

	hookURL, _ := hookServer(t)
	opts := secretOptions(map[string]string{hookEnv: hookURL})

	put("flags/a.yaml", flagsYAML(1))
	put("flags/b.yaml", flagsYAML(2))
	put("one/one.yaml", []byte(setFileOne))
	put("two/two.yaml", []byte("apiKeys: [key-two]\nflags:\n  - {key: flags/b.yaml}\n"))

	harness := startFlags(t, sources("one/"), opts, &flagStore{})
	harness.awaitGeneration(t, 1)

	_, route := harness.value("key-two")
	assert.Equal(t, flagruntime.RouteUnknown, route)

	tests := []struct {
		wantErr error
		name    string
		doc     string
	}{
		{
			name: "a connection the process does not have", wantErr: polling.ErrUnknownConnection,
			doc: conns + "  late: {type: file, path: " + dir + "}\n" +
				flagTail("    - {connection: late}\n", ""),
		},
		{
			name: "no flagSets section", wantErr: relaycore.ErrNoFlagSets,
			doc: conns + "controlPlane:\n  cacheDir: /tmp/x\n",
		},
	}

	for _, tt := range tests {
		err := harness.core.Reload(parse(t, tt.doc, opts))
		require.ErrorIs(t, err, tt.wantErr, tt.name)
	}

	// a second source is read at the next round
	require.NoError(t, harness.core.Reload(parse(t, sources("one/", "two/"), opts)))
	harness.poll(t)
	harness.awaitGeneration(t, 2)

	got, route := harness.value("key-two")
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 2, got)

	// and a removed source takes its flag sets with it
	require.NoError(t, harness.core.Reload(parse(t, sources("two/"), opts)))
	harness.poll(t)
	harness.awaitGeneration(t, 3)

	_, route = harness.value("key-one")
	assert.Equal(t, flagruntime.RouteUnknown, route)
	assert.Empty(t, harness.core.Status().Source.Runtime.PendingRestart)

	// a file that leaves the places as they are asks for no pass: the refresh that follows is the only one
	passes := harness.core.Status().FlagSources.Source.Passes

	require.NoError(t, harness.core.Reload(parse(t, sources("two/"), opts)))

	_, err := harness.core.Refresh(t.Context())
	require.NoError(t, err)
	assert.Equal(t, passes+1, harness.core.Status().FlagSources.Source.Passes)
}
