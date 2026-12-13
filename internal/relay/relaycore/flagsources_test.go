package relaycore_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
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
	"github.com/blackbirdworks/semaphore/modules/core/clock"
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

// quietTail is the part of a bootstrap file the flag sources of the bubble tests share: no jitter and an exporter. It
// has no notifier: a webhook dials a socket, and a socket is not part of a bubble.
func quietTail(sources, cacheDir string) string {
	plane := ""
	if cacheDir != "" {
		plane = "cacheDir: " + cacheDir + "\n"
	}

	return "flagSets:\n  jitter: 0\n  sources:\n" + sources + plane + "exporters:\n  tracked: {kind: log}\n"
}

// flagTail is quietTail with a notifier, for the tests that run a webhook server.
func flagTail(sources, cacheDir string) string {
	return quietTail(sources, cacheDir) +
		"notifiers:\n  hook: {kind: webhook, endpointUrl: {fromEnv: " + hookEnv + "}}\n"
}

// runFlags is the path of a user to a client through the relay core: files in a store, the core finding the flag
// set files itself, and the evaluator answering for a key. Every change goes live after one poll.
func runFlags(t *testing.T, store *flagStore) {
	t.Helper()

	store.wireHook(t)
	opts := secretOptions(store.env)

	store.put("flags/a.yaml", flagsYAML(1))
	store.put("flags/b.yaml", flagsYAML(2))
	store.put("flagsets/one.yaml", []byte(setFileOne))

	cfg := parse(t, store.doc, opts)
	rdeps, harness := newDepsIn(t, opts, store.bubble)

	if store.tune != nil {
		store.tune(rdeps)
	}

	harness.start(t, cfg, rdeps)
	harness.settle(t)

	// 1. a cold start serves the flag set, with no manifest anywhere
	harness.awaitGeneration(t, 1)

	got, route := harness.value(keyOne)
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

	got, _ = harness.value(keyOne)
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

	_, route = harness.value(keyOne)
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
				quietTail("    - {connection: src, prefix: flagsets/}\n", ""),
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

	scenario.store.wireHook(t)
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

	got, route := second.value(keyOne)
	assert.Equal(t, flagruntime.RouteFlagSet, route)
	assert.EqualValues(t, 1, got)

	// with the store back and a changed file, the generation goes above the restored one
	scenario.up()
	scenario.store.put("flags/a.yaml", flagsYAML(5))
	second.poll(t)
	second.awaitGeneration(t, 2)

	got, _ = second.value(keyOne)
	assert.EqualValues(t, 5, got)
}

// wireHook points the webhook notifier at a server of the test; a bubble test has no notifier (see [quietTail]).
func (s *flagStore) wireHook(t *testing.T) {
	t.Helper()

	if !s.bubble {
		url, _ := hookServer(t)
		s.env[hookEnv] = url
	}
}

func startFlags(t *testing.T, doc string, opts bootstrap.LoadOptions, store *flagStore) *rig {
	t.Helper()

	cfg := parse(t, doc, opts)
	deps, harness := newDepsIn(t, opts, store.bubble)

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

			return conns + quietTail(list.String(), "")
		}

		opts := secretOptions(nil)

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
					quietTail("    - {connection: late}\n", ""),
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

		_, route = harness.value(keyOne)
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
// one is refused by the bootstrap file, and a file source next to them runs. It stays out of a bubble: the mongodb and
// kubernetesConfigMap connections dial their address from background goroutines of their own.
func TestCore_StoresThatAreNotFlagSources(t *testing.T) {
	t.Parallel()

	dir := t.TempDir()
	put := filePut(t, dir)

	put("flags/a.yaml", flagsYAML(1))
	put("flagsets/one.yaml", []byte(setFileOne))

	hookURL, _ := hookServer(t)
	opts := secretOptions(
		map[string]string{
			hookEnv:     hookURL,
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

	harness := startFlags(t, conns+flagTail("    - {connection: src, prefix: flagsets/}\n", ""), opts, &flagStore{})
	harness.awaitGeneration(t, 1)

	got, _ := harness.value(keyOne)
	assert.EqualValues(t, 1, got)

	// the status of the core holds the work of the relay besides serving
	status := harness.core.Status()
	assert.Equal(t, 1, status.FlagSources.Data.FlagSets)
	assert.Zero(t, harness.core.WorkStats().RefreshWaiting)

	// a source on a connection that holds no flags (a stream) is refused by the bootstrap file
	_, err := bootstrap.Parse([]byte(conns+flagTail("    - {connection: kin}\n", "")), nil, opts)
	require.ErrorIs(t, err, bootstrap.ErrWrongConnectionType)
	require.ErrorContains(t, err, "flagSets.sources[0].connection")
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

		opts := secretOptions(nil)
		conns := "version: 2\nconnections:\n  src: {type: file, path: " + dir + "}\n"
		doc := conns + strings.Replace(
			quietTail("    - {connection: src, prefix: flagsets/}\n", filepath.Join(t.TempDir(), "cache")),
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
		_, newErr := relaycore.New(t.Context(), parse(t, conns+quietTail("    - {connection: src}\n", ""), opts),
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

		opts := secretOptions(nil)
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

// A run that is cancelled at the start of a pass, or while a round builds a changed file, ends cleanly: the listing is
// interrupted or the round rejected, the pass is not a failure, and what the relay served stays served.
func TestCore_Run_CancelledInAPass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// arm makes fire run at the point of the pass that the row names
		arm  func(deps *relaycore.Deps, fire func())
		name string
	}{
		{
			// the pass reads the time as it begins: the run ends there, before its first listing
			name: "before the first listing",
			arm: func(deps *relaycore.Deps, fire func()) {
				tune := deps.TunePolling
				deps.TunePolling = func(cfg *polling.Config) {
					tune(cfg)

					cfg.Now = func() time.Time {
						fire()

						return clock.Now()
					}
				}
			},
		},
		{
			// the engine parses the changed file: the run ends there, in the middle of the build
			name: "while a changed file is built",
			arm: func(deps *relaycore.Deps, fire func()) {
				deps.Hooks.OnParse = func(flagruntime.ParseEvent) { fire() }
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				dir, put := seedDirect(t)

				var (
					armed  atomic.Bool
					cancel context.CancelFunc
				)

				store := &flagStore{bubble: true, tune: func(deps *relaycore.Deps) {
					tt.arm(deps, func() {
						if armed.CompareAndSwap(true, false) {
							cancel()
						}
					})
				}}

				harness := startFlags(t, fileDocQuiet(dir, ""), secretOptions(nil), store)
				harness.awaitGeneration(t, 1)

				put("flags/a.yaml", flagsYAML(5))

				cancel = harness.cancel

				armed.Store(true)
				harness.poll(t)

				require.NoError(t, <-harness.runDone)
				assert.False(t, armed.Load(), "the run was cancelled at the point of the row")

				got, route := harness.value(keyOne)
				assert.Equal(t, flagruntime.RouteFlagSet, route)
				assert.EqualValues(t, 1, got)
				assert.Zero(t, harness.core.Status().FlagSources.Source.Failures)
			})
		})
	}
}

// seedDirect is a directory of flag set files and its writer: one flag set file with a flag file.
func seedDirect(t *testing.T) (string, func(string, []byte)) {
	t.Helper()

	dir := t.TempDir()
	put := filePut(t, dir)

	put("flags/a.yaml", flagsYAML(1))
	put("flagsets/one.yaml", []byte(setFileOne))

	return dir, put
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

	synctest.Wait()

	got, _ := r.value(key)
	require.EqualValues(t, want, got, "the flag set of %s serves the value", key)
}

// Without a cache directory the flag sources writes no file at all: not in the working directory, not in the temporary
// directory, however many rounds ran. It runs alone: the working directory and TMPDIR belong to the process.
func TestE2E_FlagSourcesWithoutCacheDirCreatesNoFile(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		dir, put := seedDirect(t)
		work, tmp := t.TempDir(), t.TempDir()

		t.Chdir(work)
		t.Setenv("TMPDIR", tmp)

		harness := startFlags(t, fileDocQuiet(dir, ""), secretOptions(nil), &flagStore{bubble: true})
		harness.awaitGeneration(t, 1)

		put("flags/a.yaml", flagsYAML(4))
		harness.poll(t)
		harness.awaitGeneration(t, 2)

		got, _ := harness.value(keyOne)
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

	// cacheOutcome is what the state of the cache directory of the second core says.
	type cacheOutcome struct {
		Restore        string
		DisabledReason string
		LastSaveError  string
	}

	// an administrator ignores the mode of a directory: its write is not refused
	deniedWrite := "denied"
	if os.Geteuid() == 0 {
		deniedWrite = ""
	}

	tests := []struct {
		// damage runs between the first run (which wrote the cache) and the second start
		damage func(t *testing.T, cacheDir string)
		// wipe runs while the first core runs
		wipe func(t *testing.T, cacheDir string)
		name string
		want cacheOutcome
	}{
		{
			name: "the directory is wiped while running",
			wipe: func(t *testing.T, cacheDir string) {
				t.Helper()

				// the directory leaves its place in one step: removing it file by file would race with the write
				require.NoError(t, os.Rename(cacheDir, cacheDir+".gone"))
			},
			want: cacheOutcome{Restore: cachestate.RestoreEmpty},
		},
		{
			// a file the relay did not write is refused: the relay runs without a cache directory and says why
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
			want: cacheOutcome{Restore: cachestate.RestoreDisabled, DisabledReason: "foreign-version"},
		},
		{
			// the restore reads, the write is refused and counted
			name: "the directory is read-only",
			damage: func(t *testing.T, cacheDir string) {
				t.Helper()

				require.NoError(t, os.Chmod(cacheDir, 0o500))
				t.Cleanup(func() { _ = os.Chmod(cacheDir, 0o700) })
			},
			want: cacheOutcome{Restore: cachestate.RestoreRestored, LastSaveError: deniedWrite},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			synctest.Test(t, func(t *testing.T) {
				cacheDir := filepath.Join(t.TempDir(), "cache")
				dir, put := seedDirect(t)
				doc := fileDocQuiet(dir, cacheDir)
				opts := secretOptions(nil)

				first := startFlags(t, doc, opts, &flagStore{bubble: true})
				first.awaitGeneration(t, 1)

				if tt.wipe != nil {
					tt.wipe(t, cacheDir)
				}

				put("flags/a.yaml", flagsYAML(3))
				first.poll(t)
				first.awaitGeneration(t, 2)

				got, _ := first.value(keyOne)
				assert.EqualValues(t, 3, got, "a wiped directory does not change what is served")

				stop(t, first)

				if tt.damage != nil {
					tt.damage(t, cacheDir)
				}

				// the store is reachable: the second run serves its content, whatever the directory holds
				put("flags/a.yaml", flagsYAML(5))

				second := startFlags(t, doc, opts, &flagStore{bubble: true})
				second.awaitValue(t, keyOne, 5)

				got, _ = second.value(keyOne)
				assert.EqualValues(t, 5, got)

				// a change after the start is written to the directory when the relay stops
				put("flags/a.yaml", flagsYAML(6))
				second.poll(t)
				second.awaitValue(t, keyOne, 6)
				stop(t, second)

				state := second.core.Status().Source.State
				assert.Equal(t, tt.want, cacheOutcome{state.Restore, state.DisabledReason, state.LastSaveError})
			})
		})
	}
}

func base64Key() string {
	return testsecret.Decode("YzJWamNtVjBMV3RsZVMxbWIzSXRkR1Z6ZEE9PQ==")
}
