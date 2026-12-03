package relayapp_test

import (
	"encoding/json/v2"
	"maps"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/pgfake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	pgUser     = "relay"
	pgPassword = "PLANTED-PG-PASSWORD-3141"
	pgURIEnv   = "PG_URI"
	pgTable    = "flags"
	pgFlagKey  = pgTable + ".json"
)

// pgRemote is the flag store of a relay on a table of the fake PostgreSQL server: the plain form of the bootstrap file
// (flags.sources) names the table, and a flag file that the test puts (the YAML of the shared rig, a flag file by name
// flags/<table>.yaml) is written as one row for each flag, the way GO Feature Flag stores them.
type pgRemote struct {
	*remoteStore

	srv *pgfake.Server
	env map[string]string
}

func newPGRemote(t *testing.T) *pgRemote {
	t.Helper()

	srv := pgfake.New(t)
	srv.Require(pgUser, pgPassword)

	remote := &pgRemote{srv: srv, env: map[string]string{pgURIEnv: srv.URI(pgUser, pgPassword)}}
	remote.remoteStore = &remoteStore{
		connection: "    type: postgresql\n    uri: {fromEnv: " + pgURIEnv + "}\n    maxRequestsPerSecond: 50\n",
		put: func(key string, data []byte) {
			table, ok := strings.CutPrefix(key, "flags/")
			require.True(t, ok, key)

			var flags map[string]map[string]any

			require.NoError(t, yaml.Unmarshal(data, &flags))

			rows := make([]pgfake.Row, 0, len(flags))

			for _, name := range slices.Sorted(maps.Keys(flags)) {
				config, err := json.Marshal(flags[name], jsonkit.Wire())
				require.NoError(t, err)

				rows = append(rows, pgfake.JSON(name, string(config)))
			}

			srv.Set("", strings.TrimSuffix(table, ".yaml"), rows...)
		},
		remove: func(key string) {
			srv.Drop("", strings.TrimSuffix(strings.TrimPrefix(key, "flags/"), ".yaml"))
		},
	}

	return remote
}

// plainPG is the flags section of the bootstrap file for the table.
const plainPG = "flags:\n  sources:\n    - {connection: " + connName + ", key: " + pgFlagKey + "}\n"

func (r *pgRemote) options(extra string) *rigOptions {
	return &rigOptions{
		remote: r.remoteStore, plain: plainPG, extra: extra,
		direct: func(s *store) { s.put("flags/"+pgTable+".yaml", []byte(flagYAML(1))) },
		lookupEnv: func(name string) (string, bool) {
			value, ok := r.env[name]

			return value, ok
		},
	}
}

// The relay on a table: flags served through OFREP, a changed document, a new flag document, an unchanged poll
// that makes no event, and a change stream that was open before a change is told once with the id of the new state.
func TestE2E_RelayPostgresSource(t *testing.T) {
	t.Parallel()

	remote := newPGRemote(t)
	rig := startRelay(t, remote.options("evaluation:\n  environment: test\n"))
	rig.awaitGeneration(1)

	status, value := rig.evaluate("")
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)

	observer := dialResume(t, testclient.New(t), rig.url, "", "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, "")

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	// the table is read again and is the same: no state, no event
	rig.tickRound()
	rig.tickRound()
	assert.Equal(t, state, stateID(t, rig.url, ""), "an unchanged table makes no state")

	// a changed document
	rig.store.put("flags/"+pgTable+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, value = rig.evaluate("")
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)

	told := observer.nextNot(t, state)
	assert.Equal(t, stateID(t, rig.url, ""), told.id, "the stream tells the id of the new state")

	// a new flag document in the table is served
	rig.store.put("flags/"+pgTable+".yaml", []byte(flagYAML(2)+flagYAMLOf("g", 7)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, body := doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody, jsonHeader())
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, `"value":7`)

	again := observer.next(t)
	assert.NotEqual(t, told.id, again.id, "the next event is the next change, not a second telling")
	assert.Equal(t, stateID(t, rig.url, ""), again.id)

	// every document deleted: the table is still there, so the flag file is empty and its flags are gone
	rig.store.put("flags/"+pgTable+".yaml", []byte("{}\n"))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, _ = rig.evaluate("")
	assert.Equal(t, http.StatusNotFound, status, "the flag of a deleted document is not served")

	last := observer.next(t)
	assert.NotEqual(t, again.id, last.id)
}

// A table that the server stops serving (the role is revoked, the server fails, the table is dropped) keeps
// the flags, the status shows the problem once, and the flags follow when it is back.
func TestE2E_RelayPostgresSourceKeepsFlagsWhileTheTableIsAway(t *testing.T) {
	t.Parallel()

	tests := []struct {
		away func(r *pgRemote)
		back func(r *pgRemote)
		name string
	}{
		{
			name: "the role is revoked",
			away: func(r *pgRemote) { r.srv.Inject(pgfake.FaultPermission) },
			back: func(r *pgRemote) { r.srv.Inject(pgfake.FaultNone) },
		},
		{
			name: "the server fails",
			away: func(r *pgRemote) { r.srv.Inject(pgfake.FaultShutdown) },
			back: func(r *pgRemote) { r.srv.Inject(pgfake.FaultNone) },
		},
		{
			name: "the connection is lost",
			away: func(r *pgRemote) { r.srv.Inject(pgfake.FaultDrop) },
			back: func(r *pgRemote) { r.srv.Inject(pgfake.FaultNone) },
		},
		{
			name: "the table is dropped and made again",
			away: func(r *pgRemote) { r.remove("flags/" + pgTable + ".yaml") },
			back: func(r *pgRemote) { r.put("flags/"+pgTable+".yaml", []byte(flagYAML(2))) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			remote := newPGRemote(t)

			runPGKeptWhileAway(t, remote, func() { tt.away(remote) }, func() { tt.back(remote) })
		})
	}
}

// runPGKeptWhileAway is runKeptWhileAway for the flag file of the plain form.
func runPGKeptWhileAway(t *testing.T, remote *pgRemote, away, back func()) {
	t.Helper()

	rig := startRelay(t, remote.options("evaluation:\n  environment: test\n"))
	rig.awaitGeneration(1)

	observer := dialResume(t, testclient.New(t), rig.url, "", "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, "")

	rig.store.put("flags/"+pgTable+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.poll()

	told := observer.nextNot(t, state)
	require.Equal(t, stateID(t, rig.url, ""), told.id)

	away()

	file := plainSectionFile

	problem := rig.tickUntilInfo(t, func(invalid map[string]model.FlagSourceInvalidInfo) bool {
		_, found := invalid[file]

		return found
	})[file]
	assert.True(t, problem.KeptPrevious)
	assert.Contains(t, problem.Reason, connName+"/"+pgFlagKey)

	require.True(t, rig.stderr.awaitContains(keptLine), "the log line of the kept flags")

	for range 3 {
		rig.tickRound()
	}

	assert.Equal(t, 1, strings.Count(rig.stderr.String(), keptLine), "one log line for the outage")

	status, value := rig.evaluate("")
	assert.Equal(t, http.StatusOK, status, "the flags are still served")
	assert.InDelta(t, 2, value, 0)

	back()

	rig.tickUntilInfo(t, func(invalid map[string]model.FlagSourceInvalidInfo) bool {
		_, found := invalid[file]

		return !found
	})

	rig.store.put("flags/"+pgTable+".yaml", []byte(flagYAML(3)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, value = rig.evaluate("")
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 3, value, 0)

	after := observer.next(t)
	assert.NotEqual(t, told.id, after.id)
	assert.Equal(t, stateID(t, rig.url, ""), after.id)
}

// The password of the URI and nothing of it shows in what the relay prints or serves, also while the server fails.
func TestE2E_RelayPostgresSourceNeverShowsThePassword(t *testing.T) {
	t.Parallel()

	remote := newPGRemote(t)
	rig := startRelay(t, remote.options("evaluation:\n  environment: test\nauth:\n  adminKeys: ["+adminKey+"]\n"))
	rig.awaitGeneration(1)

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	remote.srv.Inject(pgfake.FaultShutdown)
	rig.tickRound()

	outputs := make([]string, 0, 5)
	outputs = append(outputs, rig.stderr.String(), rig.stdout.String())

	for _, path := range []string{infoPath, readyPath, promMetricsPath} {
		_, body := get(t, rig.opsURL+path, http.Header{headerAPIKey: {adminKey}})
		outputs = append(outputs, body)
	}

	assert.Contains(t, rig.stderr.String(), "part of the pass failed", "the failure is in the log that is scanned")

	for _, out := range outputs {
		for _, secret := range []string{pgPassword, "PLANTED-PG", pgUser + ":", remote.srv.Host()} {
			assert.NotContains(t, out, secret)
		}
	}
}

// A flag set file on a file store names the table as one of its flag files (connection and key), so that flag sets
// with API keys read flags that live in PostgresDB.
func TestE2E_RelayPostgresFlagFileOfAFlagSetFile(t *testing.T) {
	t.Parallel()

	remote := newPGRemote(t)
	dir := t.TempDir()

	putPostgres := remote.put
	remote.connection = "    type: file\n    path: " + dir + "\n  postgres:\n" +
		"    type: postgresql\n    uri: {fromEnv: " + pgURIEnv + "}\n"
	remote.put = func(key string, data []byte) {
		if strings.HasPrefix(key, "flags/") {
			putPostgres(key, data)

			return
		}

		require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(key)), 0o750))
		require.NoError(t, os.WriteFile(filepath.Join(dir, key), data, 0o600))
	}

	opts := remote.options("evaluation:\n  environment: test\n")
	opts.plain = ""
	opts.direct = func(s *store) {
		s.put(
			"flagsets/tenant.yaml",
			[]byte("apiKeys: ["+tenantKey+"]\nflags:\n  - {connection: postgres, key: "+pgFlagKey+"}\n"),
		)
		s.put("flags/"+pgTable+".yaml", []byte(flagYAML(1)))
	}

	rig := startRelay(t, opts)
	rig.awaitGeneration(1)

	status, value := rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 1, value, 0)

	rig.store.put("flags/"+pgTable+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.poll()

	status, value = rig.evaluate(tenantKey)
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)
}
