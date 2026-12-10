//go:build docker

package relaycore_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/blackbirdworks/semaphore/internal/testsecret"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

// The path of a user through the real bootstrap file with a sentinel connection against a real Sentinel deployment (one
// master, one replica, three sentinels): the flags are served through the sentinels, the master stops, the relay keeps
// serving the last good flags while its reads fail as an unavailable source, and after the promotion of the replica it
// reads again with no restart and serves a newer value, never an older one.
func TestFlagSourcesSentinel_Failover_Docker(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		kind    string
		image   string
		server  string
		secured bool
	}{
		{
			name: bootstrap.TypeValkey, kind: bootstrap.TypeValkey, image: segmenttest.ValkeyImage,
			server: "valkey-server", secured: true,
		},
		{name: bootstrap.TypeRedis, kind: bootstrap.TypeRedis, image: segmenttest.RedisImage, server: "redis-server"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts := segmenttest.SentinelOptions{Image: tt.image, Server: tt.server}
			env := map[string]string{}
			login := ""

			if tt.secured {
				opts.DataPassword = testsecret.Decode("ZGF0YS1wdw==")
				opts.SentinelUser, opts.SentinelPassword = testsecret.Decode("c2VudGluZWwtdXNlcg=="), "sentinel-pw"
				env["DATA_PW"], env["SENTINEL_PW"] = opts.DataPassword, opts.SentinelPassword
				login = "    password: {fromEnv: DATA_PW}\n"
			}

			dep := segmenttest.StartSentinel(t, &opts)
			admin := dep.Admin(t)
			ctx := t.Context()

			require.NoError(t, admin.Set(ctx, "flags/a.yaml", flagsYAML(1), 0).Err())
			require.NoError(t, admin.Set(ctx, "flagsets/one.yaml", setFileOne, 0).Err())
			dep.AwaitReplicated(t, admin)

			sentinel := "    sentinel:\n      masterName: " + dep.MasterName + "\n      addresses: [\"" + dep.Addrs[0] +
				"\", \"" + dep.Addrs[1] + "\", \"" + dep.Addrs[2] + "\"]\n"
			if tt.secured {
				sentinel += "      username: sentinel-user\n      password: {fromEnv: SENTINEL_PW}\n"
			}

			hookURL, _ := hookServer(t)
			env[hookEnv] = hookURL
			sopts := secretOptions(env)
			doc := "version: 2\nconnections:\n  src:\n    type: " + tt.kind + "\n" + login + sentinel +
				flagTail("    - {connection: src, prefix: flagsets/}\n", "")
			harness := startFlags(t, doc, sopts, &flagStore{})

			harness.awaitGeneration(t, 1)

			got, route := harness.value("key-one")
			assert.Equal(t, flagruntime.RouteFlagSet, route)
			assert.EqualValues(t, 1, got, "served through the sentinels")

			// the master stops: the reads fail as an unavailable source and nothing is removed
			oldMaster, err := dep.MasterAddr(ctx)
			require.NoError(t, err)

			// the replica is frozen and counted down by every sentinel first: no promotion can happen during the failed pass
			dep.FreezeReplica(t)

			failuresBefore := harness.core.Status().FlagSources.Source.Failures
			stopped := time.Now()

			dep.StopMaster(t)
			harness.poll(t)

			status := harness.core.Status().FlagSources.Source
			assert.Greater(t, status.Failures, failuresBefore, "the read of the stopped master fails")
			assert.NotEmpty(t, status.LastError)
			t.Logf("%s: the failed pass says: %s", tt.name, status.LastError)
			assert.NotContains(t, status.LastError, "data-pw")
			assert.NotContains(t, status.LastError, "sentinel-pw")

			got, route = harness.value("key-one")
			assert.Equal(t, flagruntime.RouteFlagSet, route, "failure removes nothing")
			assert.EqualValues(t, 1, got)

			// the replica runs again and the sentinels promote it; a newer value is written to it
			dep.ThawReplica(t)

			newMaster := dep.AwaitNewMaster(t, oldMaster)
			assert.NotEqual(t, oldMaster, newMaster)

			require.Eventually(t, func() bool {
				return admin.Set(context.Background(), "flags/a.yaml", flagsYAML(10), 0).Err() == nil
			}, waitBound, 100*time.Millisecond, "the new master takes the write")

			// the relay reads the new master by its polls, with no restart, and the value never goes back
			var seen []int

			for begin := time.Now(); time.Since(begin) < waitBound; {
				harness.poll(t)

				got, _ = harness.value("key-one")

				value, convErr := strconv.Atoi(fmt.Sprint(got))
				require.NoError(t, convErr)

				seen = append(seen, value)

				if value == 10 {
					break
				}
			}

			t.Logf("%s: the reads failed until %s after the master stopped", tt.name, time.Since(stopped))

			assert.Equal(t, 10, seen[len(seen)-1], "the newer state is served after the failover")
			assert.IsIncreasing(t, append([]int{0}, dedupe(seen)...), "an older state is never served")

			recovered := harness.core.Status().FlagSources.Source.Failures

			harness.poll(t)
			assert.Equal(t, recovered, harness.core.Status().FlagSources.Source.Failures, "the reads succeed again")
		})
	}
}

// dedupe drops the repeats of a run of values: the values served by the polls, in the order served.
func dedupe(values []int) []int {
	var out []int

	for _, value := range values {
		if len(out) == 0 || out[len(out)-1] != value {
			out = append(out, value)
		}
	}

	return out
}
