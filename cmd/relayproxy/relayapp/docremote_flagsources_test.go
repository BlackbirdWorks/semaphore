package relayapp_test

import (
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

// docRemote is the flag store of a relay on a collection of the fake MongoDB server or a table of the fake PostgreSQL
// server: the plain form of the bootstrap file (flags.sources) names it, and a flag file that the test puts (the YAML
// of the shared rig, a flag file by name flags/<name>.yaml) is written as one document or row for each flag, the way
// GO Feature Flag stores them.
type docRemote struct {
	*remoteStore

	env map[string]string
	// faults inject and clear the failures of the fake server.
	faults docFaults
	// flagFile is the flag file of the shared rig that the test puts, flagKey the key that the bootstrap file names it
	// with.
	flagFile string
	flagKey  string
	// plain is the flags section of the bootstrap file for it.
	plain string
	// secrets are the texts that never show in what the relay prints or serves.
	secrets []string
}

// docFaults are the failures that the fake server of a kind can inject.
type docFaults struct {
	revoke   func()
	shutdown func()
	drop     func()
	none     func()
}

func (r *docRemote) options(extra string) *rigOptions {
	return &rigOptions{
		remote: r.remoteStore, plain: r.plain, extra: extra,
		direct: func(s *store) { s.put(r.flagFile, []byte(flagYAML(1))) },
		lookupEnv: func(name string) (string, bool) {
			value, ok := r.env[name]

			return value, ok
		},
	}
}

// docRemoteKind is one of the kinds that keep a flag file as documents or rows: the tests below run for each.
type docRemoteKind struct {
	newRemote func(t *testing.T) *docRemote
	name      string
	// unit is what the kind calls the place of the flags.
	unit string
	// fileConnName and fileConnBody are the connection of the kind in a bootstrap file whose first connection is a file
	// store, as the entry that follows it.
	fileConnName string
	fileConnBody string
}

func docRemoteKinds() []docRemoteKind {
	return []docRemoteKind{
		{
			name:         "mongo",
			unit:         "collection",
			newRemote:    newMongoRemote,
			fileConnName: "mongo",
			fileConnBody: "    type: mongodb\n    database: " + mongoDatabase + "\n    uri: {fromEnv: " + mongoURIEnv + "}\n",
		},
		{
			name: "postgres", unit: "table", newRemote: newPGRemote,
			fileConnName: "postgres",
			fileConnBody: "    type: postgresql\n    uri: {fromEnv: " + pgURIEnv + "}\n",
		},
	}
}

// The relay on a collection or a table: flags served through OFREP, a changed document, a new flag document, an
// unchanged poll that makes no event, and a change stream that was open before a change is told once with the id of the
// new state.
func TestE2E_RelayDocSource(t *testing.T) {
	t.Parallel()

	for _, kind := range docRemoteKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			remote := kind.newRemote(t)
			rig := startRelay(t, remote.options("evaluation:\n  environment: test\n"))
			rig.awaitGeneration(1)

			status, value := rig.evaluate("")
			assert.Equal(t, http.StatusOK, status)
			assert.InDelta(t, 1, value, 0)

			observer := dialResume(t, testclient.New(t), rig.url, "", "")
			observer.awaitConnected(t)

			state := stateID(t, rig.url, "")

			require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

			// the collection or table is read again and is the same: no state, no event
			rig.tickRound()
			rig.tickRound()
			assert.Equal(t, state, stateID(t, rig.url, ""), "an unchanged "+kind.unit+" makes no state")

			// a changed document
			rig.store.put(remote.flagFile, []byte(flagYAML(2)))
			rig.store.gen++
			rig.pollNext(rig.store.gen)

			status, value = rig.evaluate("")
			assert.Equal(t, http.StatusOK, status)
			assert.InDelta(t, 2, value, 0)

			told := observer.nextNot(t, state)
			assert.Equal(t, stateID(t, rig.url, ""), told.id, "the stream tells the id of the new state")

			// a new flag document in the collection or table is served
			rig.store.put(remote.flagFile, []byte(flagYAML(2)+flagYAMLOf("g", 7)))
			rig.store.gen++
			rig.pollNext(rig.store.gen)

			status, body := doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody, jsonHeader())
			assert.Equal(t, http.StatusOK, status)
			assert.Contains(t, body, `"value":7`)

			again := observer.next(t)
			assert.NotEqual(t, told.id, again.id, "the next event is the next change, not a second telling")
			assert.Equal(t, stateID(t, rig.url, ""), again.id)

			// every document deleted: the collection or table is still there, so the flag file is empty and its flags are gone
			rig.store.put(remote.flagFile, []byte("{}\n"))
			rig.store.gen++
			rig.pollNext(rig.store.gen)

			status, _ = rig.evaluate("")
			assert.Equal(t, http.StatusNotFound, status, "the flag of a deleted document is not served")

			last := observer.next(t)
			assert.NotEqual(t, again.id, last.id)
		})
	}
}

// A collection or table that the server stops serving (the role is revoked, the server fails, it is dropped) keeps
// the flags, the status shows the problem once, and the flags follow when it is back.
func TestE2E_RelayDocSourceKeepsFlagsWhileItIsAway(t *testing.T) {
	t.Parallel()

	for _, kind := range docRemoteKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			tests := []struct {
				away func(r *docRemote)
				back func(r *docRemote)
				name string
			}{
				{
					name: "the role is revoked",
					away: func(r *docRemote) { r.faults.revoke() },
					back: func(r *docRemote) { r.faults.none() },
				},
				{
					name: "the server fails",
					away: func(r *docRemote) { r.faults.shutdown() },
					back: func(r *docRemote) { r.faults.none() },
				},
				{
					name: "the connection is lost",
					away: func(r *docRemote) { r.faults.drop() },
					back: func(r *docRemote) { r.faults.none() },
				},
				{
					name: "the " + kind.unit + " is dropped and made again",
					away: func(r *docRemote) { r.remove(r.flagFile) },
					back: func(r *docRemote) { r.put(r.flagFile, []byte(flagYAML(2))) },
				},
			}

			for _, tt := range tests {
				t.Run(tt.name, func(t *testing.T) {
					t.Parallel()

					remote := kind.newRemote(t)

					runDocKeptWhileAway(t, remote, func() { tt.away(remote) }, func() { tt.back(remote) })
				})
			}
		})
	}
}

// runDocKeptWhileAway is runKeptWhileAway for the flag file of the plain form.
func runDocKeptWhileAway(t *testing.T, remote *docRemote, away, back func()) {
	t.Helper()

	rig := startRelay(t, remote.options("evaluation:\n  environment: test\n"))
	rig.awaitGeneration(1)

	observer := dialResume(t, testclient.New(t), rig.url, "", "")
	observer.awaitConnected(t)

	state := stateID(t, rig.url, "")

	rig.store.put(remote.flagFile, []byte(flagYAML(2)))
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
	assert.Contains(t, problem.Reason, connName+"/"+remote.flagKey)

	// a flag file that is missing may be one that a tool has not written yet: the log tells it after a second complete pass
	rig.tickRound()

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

	rig.store.put(remote.flagFile, []byte(flagYAML(3)))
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
func TestE2E_RelayDocSourceNeverShowsThePassword(t *testing.T) {
	t.Parallel()

	for _, kind := range docRemoteKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			remote := kind.newRemote(t)
			rig := startRelay(
				t,
				remote.options("evaluation:\n  environment: test\nauth:\n  adminKeys: ["+adminKey+"]\n"),
			)
			rig.awaitGeneration(1)

			require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

			remote.faults.shutdown()
			rig.tickRound()

			outputs := make([]string, 0, 5)
			outputs = append(outputs, rig.stderr.String(), rig.stdout.String())

			for _, path := range []string{infoPath, readyPath, promMetricsPath} {
				_, body := get(t, rig.opsURL+path, http.Header{headerAPIKey: {adminKey}})
				outputs = append(outputs, body)
			}

			assert.Contains(
				t,
				rig.stderr.String(),
				"part of the pass failed",
				"the failure is in the log that is scanned",
			)

			for _, out := range outputs {
				for _, secret := range remote.secrets {
					assert.NotContains(t, out, secret)
				}
			}
		})
	}
}

// A flag set file on a file store names the collection or table as one of its flag files (connection and key), so
// that flag sets with API keys read flags that live in the database.
func TestE2E_RelayDocFlagFileOfAFlagSetFile(t *testing.T) {
	t.Parallel()

	for _, kind := range docRemoteKinds() {
		t.Run(kind.name, func(t *testing.T) {
			t.Parallel()

			remote := kind.newRemote(t)
			dir := t.TempDir()

			putDoc := remote.put
			remote.connection = "    type: file\n    path: " + dir + "\n  " + kind.fileConnName + ":\n" + kind.fileConnBody
			remote.put = func(key string, data []byte) {
				if strings.HasPrefix(key, "flags/") {
					putDoc(key, data)

					return
				}

				require.NoError(t, os.MkdirAll(filepath.Join(dir, filepath.Dir(key)), 0o750))
				require.NoError(t, os.WriteFile(filepath.Join(dir, key), data, 0o600))
			}

			opts := remote.options("evaluation:\n  environment: test\n")
			opts.plain = ""
			opts.direct = func(files *store) {
				files.put(
					"flagsets/tenant.yaml",
					[]byte(
						"apiKeys: ["+tenantKey+"]\nflags:\n  - {connection: "+kind.fileConnName+", key: "+remote.flagKey+"}\n",
					),
				)
				files.put(remote.flagFile, []byte(flagYAML(1)))
			}

			rig := startRelay(t, opts)
			rig.awaitGeneration(1)

			status, value := rig.evaluate(tenantKey)
			assert.Equal(t, http.StatusOK, status)
			assert.InDelta(t, 1, value, 0)

			rig.store.put(remote.flagFile, []byte(flagYAML(2)))
			rig.store.gen++
			rig.poll()

			status, value = rig.evaluate(tenantKey)
			assert.Equal(t, http.StatusOK, status)
			assert.InDelta(t, 2, value, 0)
		})
	}
}
