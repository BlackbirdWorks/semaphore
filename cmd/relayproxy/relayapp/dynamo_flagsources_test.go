package relayapp_test

import (
	"encoding/json/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/testhelpers/dynamofake"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	dynamoTable     = "flagtable"
	dynamoFlagKey   = dynamoTable + ".json"
	dynamoAccessKey = "AKIAPLANTEDDYNAMO01"
	dynamoSecretKey = "PLANTED-DYNAMO-SECRET-2718"
	dynamoAccessEnv = "DYNAMO_ACCESS_KEY"
	dynamoSecretEnv = "DYNAMO_SECRET_KEY"
)

// dynamoRemote is the flag store of a relay on a table of the fake DynamoDB service: the plain form of the bootstrap
// file (flags.sources) names the table, and a flag file that the test puts (the YAML of the shared rig) is written as
// one item for each flag.
type dynamoRemote struct {
	*remoteStore

	srv *dynamofake.Server
	env map[string]string
}

func newDynamoRemote(t *testing.T) *dynamoRemote {
	t.Helper()

	srv := dynamofake.New(t)
	srv.RequireAccessKey(dynamoAccessKey)

	remote := &dynamoRemote{
		srv: srv, env: map[string]string{dynamoAccessEnv: dynamoAccessKey, dynamoSecretEnv: dynamoSecretKey},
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

			items := make([]string, 0, len(flags))

			for _, flag := range slices.Sorted(mapsKeys(flags)) {
				item := map[string]any{"flag": typed(flag)}
				for field, value := range flags[flag] {
					item[field] = typed(value)
				}

				raw, err := json.Marshal(item, jsonkit.Wire())
				require.NoError(t, err)

				items = append(items, string(raw))
			}

			srv.SetTable(strings.TrimSuffix(name, ".yaml"), items...)
		},
		remove: func(key string) { srv.DeleteTable(strings.TrimSuffix(strings.TrimPrefix(key, "flags/"), ".yaml")) },
	}

	return remote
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
		direct: func(s *store) { s.put("flags/"+dynamoTable+".yaml", []byte(flagYAML(1))) },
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
	rig.store.put("flags/"+dynamoTable+".yaml", []byte(flagYAML(2)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, value = rig.evaluate("")
	assert.Equal(t, http.StatusOK, status)
	assert.InDelta(t, 2, value, 0)

	told := observer.nextNot(t, state)
	assert.Equal(t, stateID(t, rig.url, ""), told.id, "the stream tells the id of the new state")

	// a new flag item is served
	rig.store.put("flags/"+dynamoTable+".yaml", []byte(flagYAML(2)+flagYAMLOf("g", 7)))
	rig.store.gen++
	rig.pollNext(rig.store.gen)

	status, body := doRequest(t, http.MethodPost, rig.url+"/ofrep/v1/evaluate/flags/g", ofrepBody, jsonHeader())
	assert.Equal(t, http.StatusOK, status)
	assert.Contains(t, body, `"value":7`)

	again := observer.next(t)
	assert.NotEqual(t, told.id, again.id, "the next event is the next change, not a second telling")

	// every item deleted: the table is still there, so the flag file is empty and its flags are gone
	rig.store.put("flags/"+dynamoTable+".yaml", []byte("{}\n"))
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
			away: func(r *dynamoRemote) { r.srv.RequireAccessKey("AKIAOTHERKEY0000001") },
			back: func(r *dynamoRemote) { r.srv.RequireAccessKey(dynamoAccessKey) },
		},
		{
			name: "the table is deleted and made again",
			away: func(r *dynamoRemote) { r.remove("flags/" + dynamoTable + ".yaml") },
			back: func(r *dynamoRemote) { r.put("flags/"+dynamoTable+".yaml", []byte(flagYAML(2))) },
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			remote := newDynamoRemote(t)
			rig := startRelay(t, remote.options("evaluation:\n  environment: test\n"))
			rig.awaitGeneration(1)

			rig.store.put("flags/"+dynamoTable+".yaml", []byte(flagYAML(2)))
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

			rig.store.put("flags/"+dynamoTable+".yaml", []byte(flagYAML(3)))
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

	remote.srv.RequireAccessKey("AKIAOTHERKEY0000001")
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
		for _, secret := range []string{dynamoAccessKey, dynamoSecretKey, "PLANTED-DYNAMO", remote.srv.URL()} {
			assert.NotContains(t, out, secret)
		}
	}
}
