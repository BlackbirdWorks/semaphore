//go:build docker

package dialtest_test

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/redisdial"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore/valkeydial"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
)

const (
	sentinelData   = "data-pw-planted"
	sentinelUser   = "sentinel-user"
	segmentKey     = "aud"
	segmentVersion = "aud-version"
)

// sentinelKind is a kind of segment store with the server that fits it.
type sentinelKind struct {
	kind   segmentstore.Kind
	name   string
	image  string
	server string
}

func sentinelKinds() []sentinelKind {
	return []sentinelKind{
		{name: bootstrap.TypeValkey, kind: valkeydial.New(), image: segmenttest.ValkeyImage, server: "valkey-server"},
		{name: bootstrap.TypeRedis, kind: redisdial.New(), image: segmenttest.RedisImage, server: "redis-server"},
	}
}

// sentinelPlan is the plan of a connection of the kind that finds its master through the sentinels of dep.
func sentinelPlan(
	t *testing.T, tt sentinelKind, dep *segmenttest.Sentinel, master, sentinelPass string,
) segmentstore.Plan {
	t.Helper()

	doc := "version: 2\nconnections:\n  c:\n    type: " + tt.name + "\n    password: {fromEnv: DATA}\n" +
		"    lookupTimeout: 2s\n" +
		"    sentinel:\n      masterName: " + master + "\n      addresses: [\"" + dep.Addrs[0] + "\", \"" + dep.Addrs[1] +
		"\", \"" + dep.Addrs[2] + "\"]\n      username: " + sentinelUser + "\n      password: {fromEnv: SENTINEL}\n"
	env := map[string]string{"DATA": sentinelData, "SENTINEL": sentinelPass}
	opts := bootstrap.LoadOptions{LookupEnv: func(name string) (string, bool) {
		value, ok := env[name]

		return value, ok
	}}

	cfg, err := bootstrap.Parse([]byte(doc), nil, opts)
	require.NoError(t, err)

	conn := cfg.Connections["c"]

	return tt.kind.Plan(&conn, &segmentstore.Env{Secrets: opts})
}

// A sentinel connection of either kind serves the lookups of a segment through the sentinels, rides out the failover of
// the master with no redial (reads fail as an unavailable store while there is no master, then answer from the new
// master), and never answers with an older state than it served before.
func TestSentinel_SegmentsAndFailover_Docker(t *testing.T) {
	t.Parallel()

	for _, tt := range sentinelKinds() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dep := segmenttest.StartSentinel(t, &segmenttest.SentinelOptions{
				Image: tt.image, Server: tt.server, DataPassword: sentinelData,
				SentinelUser: sentinelUser, SentinelPassword: sentinelPassword(),
			})
			admin := dep.Admin(t)
			ctx := t.Context()

			require.NoError(t, admin.SAdd(ctx, segmentKey, "alice").Err())
			require.NoError(t, admin.Set(ctx, segmentVersion, "7", 0).Err())
			dep.AwaitReplicated(t, admin)

			plan := sentinelPlan(t, tt, dep, dep.MasterName, sentinelPassword())

			dialCtx, cancel := context.WithTimeout(ctx, plan.DialBound)
			defer cancel()

			handle, err := plan.Dial(dialCtx)
			require.NoError(t, err)
			t.Cleanup(func() { require.NoError(t, handle.Close()) })

			binding, err := handle.Bind([]segmentruntime.BoundDefinition{
				{Name: "audience", Key: segmentKey, VersionKey: segmentVersion, Layout: segment.LayoutSet},
			})
			require.NoError(t, err)

			member := func(id string) (segment.State, error) {
				lookups := []segment.Lookup{{Segment: "audience", ID: id}}
				lookupCtx, lookupCancel := context.WithTimeout(context.Background(), plan.LookupBound)

				defer lookupCancel()

				lookupErr := binding.Provider.Contains(lookupCtx, lookups)
				if lookupErr != nil {
					return segment.NotMember, fmt.Errorf("contains: %w", lookupErr)
				}

				return lookups[0].State, nil
			}

			state, err := member("alice")
			require.NoError(t, err)
			assert.Equal(t, segment.Member, state, "served through the sentinels")

			version, err := binding.Versioner.Version(ctx, "audience")
			require.NoError(t, err)
			assert.Equal(t, "v:7", version)

			oldMaster, err := dep.MasterAddr(ctx)
			require.NoError(t, err)

			// the replica is frozen and counted down by every sentinel before the master stops, so no promotion can happen
			// while the lookup below runs: the window "no master" is held open, not raced
			dep.FreezeReplica(t)

			//idioms:allow wallclock: measures real wall-clock elapsed duration
			stopped := time.Now()

			dep.StopMaster(t)

			_, err = member("alice")
			require.Error(t, err, "no master, no answer: the lookup fails")
			assert.NotContains(t, err.Error(), sentinelData)
			assert.NotContains(t, err.Error(), sentinelPassword())

			current, err := dep.MasterAddr(ctx)
			require.NoError(t, err)
			assert.Equal(t, oldMaster, current, "no replica could be promoted while the lookup failed")

			// the replica runs again: the sentinels promote it
			dep.ThawReplica(t)
			dep.AwaitNewMaster(t, oldMaster)
			t.Logf("%s: the sentinels promoted a replica after %s", tt.name, time.Since(stopped))
			require.Eventually(t, func() bool {
				return admin.SAdd(context.Background(), segmentKey, "bob").Err() == nil &&
					admin.Set(context.Background(), segmentVersion, "8", 0).Err() == nil
			}, 30*time.Second, 100*time.Millisecond)

			// the same handle reads the new master: bob is a member, and the version is not older
			var got segment.State

			require.Eventually(t, func() bool {
				var lookupErr error

				got, lookupErr = member("bob")

				return lookupErr == nil
			}, 30*time.Second, 100*time.Millisecond, "the lookups answer again with no redial")
			assert.Equal(t, segment.Member, got)
			t.Logf("%s: lookups failed from the stop until %s", tt.name, time.Since(stopped))

			version, err = binding.Versioner.Version(ctx, "audience")
			require.NoError(t, err)
			assert.Equal(t, "v:8", version, "the state is the new master's, never older")
		})
	}
}

// A wrong sentinel password and a wrong master name fail the dial with a class of failure and no secret in the text.
func TestSentinel_DialFailures_Docker(t *testing.T) {
	t.Parallel()

	for _, tt := range sentinelKinds() {
		dep := segmenttest.StartSentinel(t, &segmenttest.SentinelOptions{
			Image: tt.image, Server: tt.server, DataPassword: sentinelData,
			SentinelUser: sentinelUser, SentinelPassword: sentinelPassword(),
		})

		rows := []struct {
			name, master, password string
		}{
			{
				name:     "a wrong sentinel password",
				master:   dep.MasterName,
				password: testsecret.Decode("d3Jvbmctc2VudGluZWwtcHctcGxhbnRlZA=="),
			},
			{name: "a wrong master name", master: "nomaster", password: sentinelPassword()},
		}

		for _, row := range rows {
			t.Run(tt.name+"/"+row.name, func(t *testing.T) {
				t.Parallel()

				plan := sentinelPlan(t, tt, dep, row.master, row.password)

				ctx, cancel := context.WithTimeout(t.Context(), plan.DialBound)
				defer cancel()

				handle, err := plan.Dial(ctx)
				if handle != nil {
					//nolint:errcheck // best-effort cleanup in test teardown
					_ = handle.Close()
				}

				require.Error(t, err)
				assert.NotContains(t, err.Error(), row.password)
				assert.NotContains(t, err.Error(), sentinelData)
				assert.NotContains(t, err.Error(), "127.0.0.1")
				t.Logf("%s, %s: %v", tt.name, row.name, err)
			})
		}
	}
}

func sentinelPassword() string {
	return testsecret.Decode("c2VudGluZWwtcHctcGxhbnRlZA==")
}
