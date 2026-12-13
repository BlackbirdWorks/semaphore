package relaycore_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/polling"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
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
	// bubble runs the core inside the synctest bubble of the test: nothing in the store is a socket.
	bubble bool
}

const (
	unservedHook   = "http://127.0.0.1:1/hook"
	setFileOne     = "name: one\napiKeys: [key-one]\nflags:\n  - {key: flags/a.yaml}\n"
	closedMongoURI = "mongodb://127.0.0.1:1"
)

// evilProblem is the status of the flag set file that runFlags writes with a connection the bootstrap file lacks.
func evilProblem() flagdata.Problem {
	return flagdata.Problem{
		File:   "src/flagsets/evil.yaml",
		Reason: `flags: the connection "elsewhere" is not one of the connections of the bootstrap file`,
		Kind:   flagdata.ProblemUnresolved,
	}
}

// brokenProblem is the status of the flag set file that runFlags breaks: the last good version still serves.
func brokenProblem() flagdata.Problem {
	return flagdata.Problem{
		File:         "src/flagsets/team/two.yaml",
		Reason:       "not a flag set file: line 1: syntax error",
		Kind:         flagdata.ProblemInvalid,
		KeptPrevious: true,
	}
}

// flagTail is the part of a bootstrap file the flag sources shares: no jitter, an exporter and a notifier.
func flagTail(sources, cacheDir string) string {
	plane := ""
	if cacheDir != "" {
		plane = "cacheDir: " + cacheDir + "\n"
	}

	return "flagSets:\n  jitter: 0\n  sources:\n" + sources + plane +
		"exporters:\n  tracked: {kind: log}\nnotifiers:\n  hook: {kind: webhook, endpointUrl: {fromEnv: " +
		hookEnv + "}}\n"
}

// runFlags is the path of a user to a client through the relay core: files in a store, the core finding the flag
// set files itself, and the evaluator answering for a key. Every change goes live after one poll.
func runFlags(t *testing.T, store *flagStore) {
	t.Helper()

	store.env[hookEnv] = store.hookURL(t)
	opts := secretOptions(store.env)

	store.put("flags/a.yaml", flagsYAML(1))
	store.put("flags/b.yaml", flagsYAML(2))
	store.put("flagsets/one.yaml", []byte(setFileOne))

	cfg := parse(t, store.doc, opts)
	rdeps, harness := newStoreDeps(t, opts, store)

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
	assert.Equal(t, []flagdata.Problem{evilProblem()}, status.Invalid)

	// 5. a flag set file that breaks keeps its last good version
	store.put("flagsets/team/two.yaml", []byte("apiKeys: [key-two\n"))
	harness.poll(t)

	got, _ = harness.value("key-two")
	assert.EqualValues(t, 2, got)
	assert.Equal(t, []flagdata.Problem{evilProblem(), brokenProblem()}, harness.core.Status().FlagSources.Data.Invalid)

	// 6. a removed flag set file removes the flag set and its key
	store.remove("flagsets/one.yaml")
	harness.poll(t)
	harness.awaitGeneration(t, 4)

	_, route = harness.value("key-one")
	assert.Equal(t, flagruntime.RouteUnknown, route)

	got, _ = harness.value("key-two")
	assert.EqualValues(t, 2, got)
}

// The flag sources on a directory.
func TestE2E_FlagSourcesFiles(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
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
			bubble: true,
		})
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

	scenario.store.env[hookEnv] = scenario.store.hookURL(t)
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

// hookURL is the address of the webhook notifier: a server of the test, or inside a bubble an address that nobody
// serves (a socket that waits for a call is not blocked for good, and the flag sources of these tests send none).
func (s *flagStore) hookURL(t *testing.T) string {
	t.Helper()

	if s.bubble {
		return unservedHook
	}

	url, _ := hookServer(t)

	return url
}

func newStoreDeps(t *testing.T, opts bootstrap.LoadOptions, store *flagStore) (*relaycore.Deps, *rig) {
	t.Helper()

	return newDepsIn(t, opts, store.bubble)
}

func startFlags(t *testing.T, doc string, opts bootstrap.LoadOptions, store *flagStore) *rig {
	t.Helper()

	cfg := parse(t, doc, opts)
	deps, harness := newStoreDeps(t, opts, store)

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

	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		put := filePut(t, dir)
		conns := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n"
		sources := func(prefixes ...string) string {
			var list strings.Builder

			for _, prefix := range prefixes {
				_, _ = list.WriteString("    - {connection: src, prefix: " + prefix + "}\n")
			}

			return conns + flagTail(list.String(), "")
		}

		opts := secretOptions(map[string]string{hookEnv: unservedHook})

		put("flags/a.yaml", flagsYAML(1))
		put("flags/b.yaml", flagsYAML(2))
		put("one/one.yaml", []byte(setFileOne))
		put("two/two.yaml", []byte("apiKeys: [key-two]\nflags:\n  - {key: flags/b.yaml}\n"))

		harness := startFlags(t, sources("one/"), opts, &flagStore{bubble: true})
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
				doc: conns + "cacheDir: /tmp/x\n",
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

		// a file that leaves the places as they are asks for no pass: the refresh that follows is the only one. A refresh
		// first, so that the pass that the last change of the places asked for is over when the count is read.
		_, err := harness.core.Refresh(t.Context())
		require.NoError(t, err)

		passes := harness.core.Status().FlagSources.Source.Passes

		require.NoError(t, harness.core.Reload(parse(t, sources("two/"), opts)))

		_, err = harness.core.Refresh(t.Context())
		require.NoError(t, err)
		assert.Equal(t, passes+1, harness.core.Status().FlagSources.Source.Passes)
	})
}

// The connections of the other store kinds (http, Google Cloud Storage, Azure Blob Storage) are built with the others:
// the code of the stores is kept so that they can become flag sources. They can not list yet, so a flag source on
// one is
// refused by the bootstrap file, and a file source next to them runs.
func TestCore_StoresThatAreNotFlagSources(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		put := filePut(t, dir)

		put("flags/a.yaml", flagsYAML(1))
		put("flagsets/one.yaml", []byte(setFileOne))

		opts := secretOptions(
			map[string]string{
				hookEnv:     unservedHook,
				"AZ_KEY":    base64Key(),
				mongoURIEnv: closedMongoURI,
				"PG_URI":    "postgres://u:" + testsecret.Decode("cA==") + "@127.0.0.1:1/db",
			},
		)

		conns := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n" +
			"  mdb: {type: mongodb, database: flags, uri: {fromEnv: MONGO_URI}}\n" +
			"  pg: {type: postgresql, uri: {fromEnv: PG_URI}}\n" +
			"  web: {type: http, url: \"http://127.0.0.1:1/flags\"}\n" +
			"  kin: {type: kinesis, region: us-east-1}\n" +
			"  gcs: {type: googleStorage, bucket: b, endpoint: \"http://127.0.0.1:1\"}\n" +
			"  az: {type: azureBlobStorage, accountName: acct, container: c, endpoint: \"http://127.0.0.1:1\"," +
			" accountKey: {fromEnv: AZ_KEY}}\n" +
			"  cm: {type: kubernetesConfigMap, namespace: flags, configMap: sets, endpoint: \"http://127.0.0.1:1\"}\n"

		doc := conns + flagTail("    - {connection: src, prefix: flagsets/}\n", "")
		harness := startFlags(t, doc, opts, &flagStore{bubble: true})
		harness.awaitGeneration(t, 1)

		got, _ := harness.value("key-one")
		assert.EqualValues(t, 1, got)

		// the status of the core holds the work of the relay besides serving
		status := harness.core.Status()
		assert.Equal(t, 1, status.FlagSources.Data.FlagSets)
		assert.Zero(t, harness.core.WorkStats().RefreshWaiting)

		// a source on a connection that holds no flags (a stream) is refused by the bootstrap file
		_, err := bootstrap.Parse([]byte(conns+flagTail("    - {connection: kin}\n", "")), nil, opts)
		require.ErrorIs(t, err, bootstrap.ErrWrongConnectionType)
		require.ErrorContains(t, err, "flagSets.sources[0].connection")
	})
}

// The relay registers the series of the flag sources, and the limits of the bootstrap file reach the flag data: a file
// with more objects than flagSets.maxObjects fails the pass, and the error of a build step names the setting.
func TestCore_FlagSourceMetricsAndLimits(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		put := filePut(t, dir)

		put("flags/a.yaml", flagsYAML(1))
		put("flagsets/one.yaml", []byte(setFileOne))

		opts := secretOptions(map[string]string{hookEnv: unservedHook})
		conns := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n"
		doc := conns + strings.Replace(
			flagTail("    - {connection: src, prefix: flagsets/}\n", filepath.Join(t.TempDir(), "cache")),
			"flagSets:\n", "flagSets:\n  maxObjects: 3\n", 1,
		)

		deps, harness := newBubbleDeps(t, opts)
		registry := prom.NewRegistry()
		deps.Registerer = registry

		harness.start(t, parse(t, doc, opts), deps)
		harness.settle(t)
		harness.awaitGeneration(t, 1)

		families, err := registry.Gather()
		require.NoError(t, err)

		var names []string

		for _, family := range families {
			if strings.HasPrefix(family.GetName(), "semaphore_flagsource_") {
				names = append(names, family.GetName())
			}
		}

		assert.Subset(t, names, []string{"semaphore_flagsource_generation", "semaphore_flagsource_passes_total"})

		// the work of the relay besides serving: the cache directory has written the first generation
		synctest.Wait()
		assert.Positive(t, harness.core.WorkStats().StateWriter.Indexed)

		// four flag set files are over the limit of three
		put("flags/b.yaml", flagsYAML(2))
		put("flagsets/two.yaml", []byte("apiKeys: [key-two]\nflags:\n  - {key: flags/b.yaml}\n"))
		put("flagsets/three.yaml", []byte("apiKeys: [key-three]\nflags:\n  - {key: flags/a.yaml}\n"))
		put("flagsets/four.yaml", []byte("apiKeys: [key-four]\nflags:\n  - {key: flags/b.yaml}\n"))
		harness.poll(t)

		status := harness.core.Status().FlagSources
		assert.Equal(t, uint64(1), status.Source.Failures)
		assert.Contains(t, status.Source.LastError, "flag set files, the limit is 3")

		// a build step that fails names the setting
		_, newErr := relaycore.New(t.Context(), parse(t, conns+flagTail("    - {connection: src}\n", ""), opts),
			&relaycore.Deps{Registerer: registry, Secrets: opts})
		require.Error(t, newErr, "the series are registered already")
		assert.Contains(t, newErr.Error(), "observability.metrics")

		buildErr, ok := errors.AsType[*relaycore.BuildError](newErr)
		require.True(t, ok)
		assert.NotEmpty(t, buildErr.Path)
	})
}

// The `flags` section reloads live: a new entry is read at once, a removed entry takes its flags with it, and a file
// that has neither the section nor flagSets.sources is refused while the relay keeps what it has.
func TestCore_Reload_FlagsSection(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		dir := t.TempDir()
		put := filePut(t, dir)

		put("flags/a.yaml", flagsYAML(1))
		put("more/b.yaml", []byte("g:\n  variations: {v: 9}\n  defaultRule: {variation: v}\n"))

		opts := secretOptions(map[string]string{hookEnv: unservedHook})
		conns := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n"
		doc := func(entries string) string {
			return conns + "flags:\n  sources:\n" + entries + "flagSets:\n  jitter: 0\nexporters:\n  tracked: {kind: log}\n"
		}

		harness := startFlags(t, doc("    - {connection: src, prefix: flags/}\n"), opts, &flagStore{bubble: true})
		harness.awaitGeneration(t, 1)

		got, route := harness.value("")
		assert.Equal(t, flagruntime.RouteFlagSet, route)
		assert.EqualValues(t, 1, got)

		// a file that names nothing to read is refused
		_, parseErr := bootstrap.Parse([]byte(conns+"flagSets:\n  jitter: 0\n"), nil, opts)
		require.ErrorIs(t, parseErr, bootstrap.ErrMissingValue)
		require.ErrorIs(t, harness.core.Reload(&bootstrap.Config{Version: bootstrap.Version}), relaycore.ErrNoFlagSets)

		// a second entry is read at once
		require.NoError(t, harness.core.Reload(parse(
			t, doc("    - {connection: src, prefix: flags/}\n    - {connection: src, key: more/b.yaml}\n"), opts,
		)))
		harness.poll(t)
		harness.awaitGeneration(t, 2)

		assert.Equal(t, 2, harness.core.Status().FlagSources.Data.Flags)

		// the entry removed: its flags are gone
		require.NoError(t, harness.core.Reload(parse(t, doc("    - {connection: src, prefix: flags/}\n"), opts)))
		harness.poll(t)
		harness.awaitGeneration(t, 3)

		assert.Equal(t, 1, harness.core.Status().FlagSources.Data.Flags)
	})
}

// directDir is a directory of flag set files for the flag sources, with a bootstrap file that reads it.
type directDir struct {
	put      func(string, []byte)
	opts     bootstrap.LoadOptions
	dir      string
	cacheDir string
}

func newDirectDir(t *testing.T, cacheDir string) *directDir {
	t.Helper()

	dir := t.TempDir()
	put := filePut(t, dir)

	put("flags/a.yaml", flagsYAML(1))
	put("flagsets/one.yaml", []byte(setFileOne))

	return &directDir{
		dir: dir, cacheDir: cacheDir, put: put, opts: secretOptions(map[string]string{hookEnv: unservedHook}),
	}
}

func (d *directDir) doc() string {
	return "version: 2\nconnections:\n  src: {type: file, path: " + d.dir + "}\n" +
		flagTail("    - {connection: src, prefix: flagsets/}\n", d.cacheDir)
}

// stop ends a core and waits for its cache directory to be written.
func stop(t *testing.T, harness *rig) {
	t.Helper()

	harness.cancel()

	ctx, cancel := context.WithTimeout(context.Background(), waitBound)
	defer cancel()

	require.NoError(t, harness.core.Shutdown(ctx))
}

// awaitValue waits until the flag set of the key serves the value; the generation is not the point (a restored cache
// starts above 1).
func (r *rig) awaitValue(t *testing.T, key string, want int) {
	t.Helper()

	if r.bubble {
		synctest.Wait()

		got, _ := r.value(key)
		require.EqualValues(t, want, got, "the flag set of %s serves the value", key)

		return
	}

	timeout := time.After(waitBound)

	for {
		got, _ := r.value(key)
		if got == want {
			return
		}

		select {
		case <-r.rounds:
		case <-timeout:
			require.FailNow(t, "the value did not come", "key %s want %d got %v", key, want, got)
		}
	}
}

// Without a cache directory the flag sources writes no file at all: not in the working directory, not in the temporary
// directory, however many rounds ran. It runs alone: the working directory and TMPDIR belong to the process.
func TestE2E_FlagSourcesWithoutCacheDirCreatesNoFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		data := newDirectDir(t, "")
		work, tmp := t.TempDir(), t.TempDir()

		t.Chdir(work)
		t.Setenv("TMPDIR", tmp)

		harness := startFlags(t, data.doc(), data.opts, &flagStore{bubble: true})
		harness.awaitGeneration(t, 1)

		data.put("flags/a.yaml", flagsYAML(4))
		harness.poll(t)
		harness.awaitGeneration(t, 2)

		got, _ := harness.value("key-one")
		assert.EqualValues(t, 4, got)

		stop(t, harness)

		for _, dir := range []string{work, tmp} {
			entries, err := os.ReadDir(dir)
			require.NoError(t, err)
			assert.Empty(t, entries, dir)
		}

		assert.False(t, harness.core.Status().Source.State.Enabled)
	})
}

// A cache directory that is wiped while the relay runs, one whose files are corrupt at the start, and one that cannot
// be written never stop the relay: what it serves is the content of the store once the store can be reached, and the
// state of the directory says what happened.
func TestE2E_FlagSourcesCacheDirFailuresAreNeverFatal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// damage runs between the first run (which wrote the cache) and the second start
		damage func(t *testing.T, cacheDir string)
		// wipe runs while the first core runs
		wipe func(t *testing.T, cacheDir string)
		// check tells what the state of the second core must say
		check func(t *testing.T, state *cachestate.StateStatus, disabled string)
		name  string
	}{
		{
			name: "the directory is wiped while running",
			wipe: func(t *testing.T, cacheDir string) {
				t.Helper()

				// the directory leaves its place in one step: removing it file by file would race with the write
				require.NoError(t, os.Rename(cacheDir, cacheDir+".gone"))
			},
		},
		{
			name: "a cached file is corrupt at the start",
			damage: func(t *testing.T, cacheDir string) {
				t.Helper()

				corrupted := 0

				require.NoError(t, filepath.WalkDir(cacheDir, func(path string, entry os.DirEntry, err error) error {
					if err != nil || entry.IsDir() || entry.Name() == "lock" {
						return err
					}

					corrupted++

					return os.WriteFile(path, []byte("not what was written"), 0o600)
				}))
				require.Positive(t, corrupted)
			},
			check: func(t *testing.T, state *cachestate.StateStatus, disabled string) {
				t.Helper()

				// a file the relay did not write is refused: the relay runs without a cache directory and says why
				assert.NotEqual(t, cachestate.RestoreRestored, state.Restore)
				assert.NotEmpty(t, disabled)
				assert.Equal(t, disabled, state.DisabledReason)
			},
		},
		{
			name: "the directory is read-only",
			damage: func(t *testing.T, cacheDir string) {
				t.Helper()

				require.NoError(t, os.Chmod(cacheDir, 0o500))
				t.Cleanup(func() { _ = os.Chmod(cacheDir, 0o700) })
			},
			check: func(t *testing.T, state *cachestate.StateStatus, _ string) {
				t.Helper()

				// the restore reads, the write is refused and counted; an administrator ignores the mode
				if os.Geteuid() == 0 {
					return
				}

				assert.Equal(t, cachestate.RestoreRestored, state.Restore)
				assert.Positive(t, state.SaveErrors)
				assert.NotEmpty(t, state.LastSaveError)
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cacheDir := filepath.Join(t.TempDir(), "cache")
				data := newDirectDir(t, cacheDir)

				first := startFlags(t, data.doc(), data.opts, &flagStore{bubble: true})
				first.awaitGeneration(t, 1)

				if tt.wipe != nil {
					tt.wipe(t, cacheDir)
				}

				data.put("flags/a.yaml", flagsYAML(3))
				first.poll(t)
				first.awaitGeneration(t, 2)

				got, _ := first.value("key-one")
				assert.EqualValues(t, 3, got, "a wiped directory does not change what is served")

				stop(t, first)

				if tt.damage != nil {
					tt.damage(t, cacheDir)
				}

				// the store is reachable: the second run serves its content, whatever the directory holds
				data.put("flags/a.yaml", flagsYAML(5))

				second := startFlags(t, data.doc(), data.opts, &flagStore{bubble: true})
				second.awaitValue(t, "key-one", 5)

				got, _ = second.value("key-one")
				assert.EqualValues(t, 5, got)

				// a change after the start is written to the directory when the relay stops
				data.put("flags/a.yaml", flagsYAML(6))
				second.poll(t)
				second.awaitValue(t, "key-one", 6)
				stop(t, second)

				if tt.check != nil {
					status := second.core.Status()
					tt.check(t, &status.Source.State, status.CacheDirDisabled)
				}
			})
		})
	}
}

func base64Key() string {
	return testsecret.Decode("YzJWamNtVjBMV3RsZVMxbWIzSXRkR1Z6ZEE9PQ==")
}
