package relayapp_test

import (
	"encoding/json/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	dynamoFile      = "flagtable"
	dynamoTable     = "semaphore_flags"
	dynamoFlagKey   = dynamoFile + ".json"
	dynamoAccessEnv = "DYNAMO_ACCESS_KEY"
	dynamoSecretEnv = "DYNAMO_SECRET_KEY"
)

// dynamoRemote is the flag store of a relay on the single table of the fake DynamoDB service: the plain form of the
// bootstrap file (flags.sources) names the file, and a flag file that the test puts (the YAML of the shared rig) is
// written as one item for each flag, with a growing update time. A flag that the new file lacks gets a tombstone.
type dynamoRemote struct {
	*remoteStore

	srv  *dynamofake.Server
	env  map[string]string
	held map[string][]string
	upd  int64
	mu   sync.Mutex

	created bool
}

func newDynamoRemote(t *testing.T) *dynamoRemote {
	t.Helper()

	srv := dynamofake.New(t)
	srv.RequireAccessKey(dynamoAccessKey())

	remote := &dynamoRemote{
		srv: srv, env: map[string]string{dynamoAccessEnv: dynamoAccessKey(), dynamoSecretEnv: dynamoSecretKey()},
		held: map[string][]string{}, upd: 1_000_000,
	}
	remote.remoteStore = &remoteStore{
		connection: "    type: dynamodb\n    region: us-east-1\n    endpoint: " + srv.URL() + "\n" +
			"    credentials:\n      type: static\n      accessKeyId: {fromEnv: " + dynamoAccessEnv + "}\n" +
			"      secretAccessKey: {fromEnv: " + dynamoSecretEnv + "}\n    retry: {maxAttempts: 1}\n" +
			"    maxRequestsPerSecond: 50\n",
		put: func(key string, data []byte) {
			name, ok := strings.CutPrefix(key, "flags/")
			require.True(t, ok, key)

			var flags map[string]map[string]any

			require.NoError(t, yaml.Unmarshal(data, &flags))

			remote.write(t, strings.TrimSuffix(name, ".yaml"), flags)
		},
		remove: func(string) {
			remote.mu.Lock()
			defer remote.mu.Unlock()

			srv.DeleteTable(dynamoTable)

			remote.held = map[string][]string{}
			remote.created = false
		},
	}

	return remote
}

// write makes the items of the file the flags: one item each, and a tombstone for a flag it had and has not any more.
func (r *dynamoRemote) write(t *testing.T, file string, flags map[string]map[string]any) {
	t.Helper()

	r.mu.Lock()
	defer r.mu.Unlock()

	if !r.created {
		r.srv.CreateFlagTable(dynamoTable)

		r.created = true
	}

	for _, flag := range r.held[file] {
		if _, still := flags[flag]; !still {
			r.upd++
			require.NoError(t, r.srv.PutTombstone(dynamoTable, file, flag, r.upd))
		}
	}

	r.held[file] = slices.Sorted(mapsKeys(flags))

	for _, flag := range r.held[file] {
		fields := map[string]any{}
		for field, value := range flags[flag] {
			fields[field] = typed(value)
		}

		raw, err := json.Marshal(fields, jsonkit.Wire())
		require.NoError(t, err)

		r.upd++
		require.NoError(t, r.srv.PutFlag(dynamoTable, file, flag, string(raw), r.upd))
	}
}

// typed is a value in the typed JSON form of DynamoDB.
func typed(value any) map[string]any {
	switch val := value.(type) {
	case string:
		return map[string]any{"S": val}
	case bool:
		return map[string]any{"BOOL": val}
	case int:
		return map[string]any{"N": strconv.Itoa(val)}
	case float64:
		return map[string]any{"N": strconv.FormatFloat(val, 'f', -1, 64)}
	case []any:
		list := make([]any, 0, len(val))
		for _, item := range val {
			list = append(list, typed(item))
		}

		return map[string]any{"L": list}
	case map[string]any:
		object := map[string]any{}
		for name, item := range val {
			object[name] = typed(item)
		}

		return map[string]any{"M": object}
	}

	return map[string]any{"NULL": true}
}

const plainDynamo = "flags:\n  sources:\n    - {connection: " + connName + ", key: " + dynamoFlagKey + "}\n"

func (r *dynamoRemote) options(extra string) *rigOptions {
	return &rigOptions{
		remote: r.remoteStore, plain: plainDynamo, extra: extra,
		direct: func(s *store) { s.put("flags/"+dynamoFile+".yaml", []byte(flagYAML(1))) },
		lookupEnv: func(name string) (string, bool) {
			value, ok := r.env[name]

			return value, ok
		},
	}
}

// The relay on a table: flags served through OFREP, a changed item, a new flag item, an unchanged poll that makes no
// event, and a change stream that was open before a change is told once with the id of the new state.
func TestE2E_RelayDynamoSource(t *testing.T) {
	t.Parallel()

	remote := newDynamoRemote(t)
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

	// a changed item
	rig.store.put("flags/"+dynamoFile+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, value = rig.evaluate("")
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)

	told := observer.nextNot(t, state)
	assert.Equal(t, stateID(t, rig.url, ""), told.id, "the stream tells the id of the new state")

	// a new flag item is served
	rig.store.put("flags/"+dynamoFile+".yaml", []byte(flagYAML(2)+flagYAMLOf("g", 7)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, body := doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody, jsonHeader())
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, `"value":7`)

	again := observer.next(t)
	assert.NotEqual(t, told.id, again.id, "the next event is the next change, not a second telling")

	// every item deleted: the table is still there, so the flag file is empty and its flags are gone
	rig.store.put("flags/"+dynamoFile+".yaml", []byte("{}\n"))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, _ = rig.evaluate("")
	assert.Equal(t, http.StatusNotFound, status, "the flag of a deleted item is not served")

	last := observer.next(t)
	assert.NotEqual(t, again.id, last.id)
}

// A table that the service stops serving (the permission is revoked, the table is deleted and made again) keeps the
// flags, the status shows the problem once, and the flags follow when it is back.
func TestE2E_RelayDynamoSourceKeepsFlagsWhileTheTableIsAway(t *testing.T) {
	t.Parallel()

	tests := []struct {
		away func(r *dynamoRemote)
		back func(r *dynamoRemote)
		name string
	}{
		{
			name: "the permission is revoked",
			away: func(r *dynamoRemote) { r.srv.RequireAccessKey(testsecret.Decode("QUtJQU9USEVSS0VZMDAwMDAwMQ==")) },
			back: func(r *dynamoRemote) { r.srv.RequireAccessKey(dynamoAccessKey()) },
		},
		{
			name: "the table is deleted and made again",
			away: func(r *dynamoRemote) { r.remove("flags/" + dynamoFile + ".yaml") },
			back: func(r *dynamoRemote) { r.put("flags/"+dynamoFile+".yaml", []byte(flagYAML(2))) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			remote := newDynamoRemote(t)
			rig := startRelay(t, remote.options("evaluation:\n  environment: test\n"))
			rig.awaitGeneration(1)

			rig.store.put("flags/"+dynamoFile+".yaml", []byte(flagYAML(2)))
			rig.store.gen++
			rig.poll()

			tt.away(remote)

			file := plainSectionFile

			problem := rig.tickUntilInfo(t, func(invalid map[string]model.FlagSourceInvalidInfo) bool {
				_, found := invalid[file]

				return found
			})[file]
			assert.True(t, problem.KeptPrevious)
			assert.Contains(t, problem.Reason, connName+"/"+dynamoFlagKey)

			// a flag file that is missing may be one that a tool has not written yet: the log tells it after a second complete pass
			rig.tickRound()

			require.True(t, rig.stderr.awaitContains(keptLine), "the log line of the kept flags")
			require.True(t, rig.stderr.awaitContains(connName+"/"+dynamoFlagKey), "the log line names the file")

			for range 3 {
				rig.tickRound()
			}

			assert.Equal(t, 1, strings.Count(rig.stderr.String(), keptLine), "one log line for the outage")

			status, value := rig.evaluate("")
			assert.Equal(t, http.StatusOK, status, "the flags are still served")
			assert.InDelta(t, 2, value, 0)

			tt.back(remote)

			rig.tickUntilInfo(t, func(invalid map[string]model.FlagSourceInvalidInfo) bool {
				_, found := invalid[file]

				return !found
			})

			rig.store.put("flags/"+dynamoFile+".yaml", []byte(flagYAML(3)))
			rig.store.gen++
			rig.pollNext(rig.store.gen)

			status, value = rig.evaluate("")
			assert.Equal(t, http.StatusOK, status)
			assert.InDelta(t, 3, value, 0)
		})
	}
}

// The keys of the connection and nothing of them show in what the relay prints or serves, also while the service
// refuses them.
func TestE2E_RelayDynamoSourceNeverShowsTheKeys(t *testing.T) {
	t.Parallel()

	remote := newDynamoRemote(t)
	rig := startRelay(t, remote.options("evaluation:\n  environment: test\nauth:\n  adminKeys: ["+adminKey+"]\n"))
	rig.awaitGeneration(1)

	require.True(t, recv(rig.sched.entered), "the reader did not end its first round")

	remote.srv.RequireAccessKey(testsecret.Decode("QUtJQU9USEVSS0VZMDAwMDAwMQ=="))
	rig.tickRound()
	rig.awaitPassesHandled(adminKey)

	outputs := make([]string, 0, 5)
	outputs = append(outputs, rig.stderr.String(), rig.stdout.String())

	for _, path := range []string{infoPath, readyPath, promMetricsPath} {
		_, body := get(t, rig.opsURL+path, http.Header{headerAPIKey: {adminKey}})
		outputs = append(outputs, body)
	}

	assert.Contains(
		t,
		rig.stderr.String(),
		"the store refuses the object (denied)",
		"the failure is in the log that is scanned",
	)

	for _, out := range outputs {
		for _, secret := range []string{dynamoAccessKey(), dynamoSecretKey(), "PLANTED-DYNAMO", remote.srv.URL()} {
			assert.NotContains(t, out, secret)
		}
	}
}

func dynamoAccessKey() string {
	return testsecret.Decode("QUtJQVBMQU5URUREWU5BTU8wMQ==")
}

func dynamoSecretKey() string {
	return testsecret.Decode("UExBTlRFRC1EWU5BTU8tU0VDUkVULTI3MTg=")
}
